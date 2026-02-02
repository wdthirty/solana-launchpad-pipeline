/**
 * Kinesis Consumer
 *
 * Consumes swap transactions from the meteora-swaps Kinesis stream.
 * Uses the Kinesis Client Library (KCL) pattern for reliable processing.
 */

import {
  KinesisClient,
  GetRecordsCommand,
  GetShardIteratorCommand,
  DescribeStreamCommand,
} from '@aws-sdk/client-kinesis';

export interface KinesisRecord {
  data: Buffer;
  sequenceNumber: string;
  partitionKey: string;
}

export interface KinesisConsumerConfig {
  streamName: string;
  region: string;
  /** Batch size for GetRecords (max 10000) */
  batchSize: number;
  /** Polling interval in ms when no records */
  pollIntervalMs: number;
  /** Callback for processing records */
  onRecords: (records: KinesisRecord[]) => Promise<void>;
  /** Callback for errors */
  onError: (error: Error) => void;
}

interface ShardState {
  shardId: string;
  iterator: string | null;
  lastSequenceNumber: string | null;
}

export class KinesisConsumer {
  private client: KinesisClient;
  private config: KinesisConsumerConfig;
  private shards: Map<string, ShardState> = new Map();
  private isRunning = false;
  private pollTimers: Map<string, NodeJS.Timeout> = new Map();

  // Metrics
  private metrics = {
    recordsReceived: 0,
    recordsProcessed: 0,
    errors: 0,
    emptyPolls: 0,
    throttleEvents: 0,
  };

  // Retry configuration
  private readonly MAX_RETRIES = 10;
  private readonly INITIAL_RETRY_DELAY_MS = 2000;
  private readonly MAX_RETRY_DELAY_MS = 60000;

  // Throttle backoff state per shard
  private shardBackoff: Map<string, number> = new Map();
  private readonly BASE_BACKOFF_MS = 1000;
  private readonly MAX_BACKOFF_MS = 30000;

  constructor(config: KinesisConsumerConfig) {
    this.config = config;
    this.client = new KinesisClient({ region: config.region });
  }

  /**
   * Sleep for a given number of milliseconds
   */
  private sleep(ms: number): Promise<void> {
    return new Promise(resolve => setTimeout(resolve, ms));
  }

  /**
   * Start consuming from the stream with retry logic
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Consumer is already running');
    }

    console.log(`[KinesisConsumer] Starting consumer for stream: ${this.config.streamName}`);

    // Discover shards with retry logic
    let lastError: Error | null = null;
    for (let attempt = 1; attempt <= this.MAX_RETRIES; attempt++) {
      try {
        await this.discoverShards();
        lastError = null;
        break;
      } catch (error) {
        lastError = error as Error;
        const delay = Math.min(
          this.INITIAL_RETRY_DELAY_MS * Math.pow(2, attempt - 1),
          this.MAX_RETRY_DELAY_MS
        );
        console.log(
          `[KinesisConsumer] Failed to discover shards (attempt ${attempt}/${this.MAX_RETRIES}): ${lastError.message}. Retrying in ${delay}ms...`
        );
        await this.sleep(delay);
      }
    }

    if (lastError) {
      throw new Error(`Failed to connect to Kinesis stream after ${this.MAX_RETRIES} attempts: ${lastError.message}`);
    }

    this.isRunning = true;

    // Start polling each shard
    for (const [shardId] of this.shards) {
      await this.initializeShard(shardId);
      this.startPolling(shardId);
    }

    console.log(`[KinesisConsumer] Started consuming from ${this.shards.size} shards`);
  }

  /**
   * Discover shards in the stream
   */
  private async discoverShards(): Promise<void> {
    const command = new DescribeStreamCommand({
      StreamName: this.config.streamName,
    });

    const response = await this.client.send(command);
    const shards = response.StreamDescription?.Shards || [];

    for (const shard of shards) {
      if (shard.ShardId) {
        this.shards.set(shard.ShardId, {
          shardId: shard.ShardId,
          iterator: null,
          lastSequenceNumber: null,
        });
      }
    }
  }

  /**
   * Initialize a shard iterator
   */
  private async initializeShard(shardId: string): Promise<void> {
    const state = this.shards.get(shardId);
    if (!state) return;

    const command = new GetShardIteratorCommand({
      StreamName: this.config.streamName,
      ShardId: shardId,
      // Start from latest to only process new records
      ShardIteratorType: 'LATEST',
    });

    const response = await this.client.send(command);
    state.iterator = response.ShardIterator || null;
  }

  /**
   * Start polling a shard for records
   */
  private startPolling(shardId: string): void {
    const poll = async () => {
      if (!this.isRunning) return;

      const state = this.shards.get(shardId);
      if (!state || !state.iterator) {
        // Re-initialize shard iterator
        await this.initializeShard(shardId);
        this.scheduleNextPoll(shardId);
        return;
      }

      try {
        const command = new GetRecordsCommand({
          ShardIterator: state.iterator,
          Limit: this.config.batchSize,
        });

        const response = await this.client.send(command);

        // Update iterator for next poll
        state.iterator = response.NextShardIterator || null;

        const records = response.Records || [];

        if (records.length > 0) {
          this.metrics.recordsReceived += records.length;

          // Convert to our record format
          const kinesisRecords: KinesisRecord[] = records.map(r => ({
            data: Buffer.from(r.Data || new Uint8Array()),
            sequenceNumber: r.SequenceNumber || '',
            partitionKey: r.PartitionKey || '',
          }));

          // Process records
          await this.config.onRecords(kinesisRecords);
          this.metrics.recordsProcessed += records.length;

          // Update last sequence number
          const lastRecord = records[records.length - 1];
          if (lastRecord?.SequenceNumber) {
            state.lastSequenceNumber = lastRecord.SequenceNumber;
          }
        } else {
          this.metrics.emptyPolls++;
        }
      } catch (error) {
        this.metrics.errors++;
        const errorObj = error as Error;
        this.config.onError(errorObj);

        // Handle throttling with exponential backoff
        if (errorObj.name === 'ProvisionedThroughputExceededException') {
          this.metrics.throttleEvents++;
          const currentBackoff = this.shardBackoff.get(shardId) || this.BASE_BACKOFF_MS;
          const nextBackoff = Math.min(currentBackoff * 2, this.MAX_BACKOFF_MS);
          this.shardBackoff.set(shardId, nextBackoff);
          console.log(`[KinesisConsumer] Throttled on shard ${shardId}, backing off ${currentBackoff}ms`);
          this.scheduleNextPoll(shardId, currentBackoff);
          return;
        }

        // Check if we need to re-initialize the iterator
        if (errorObj.name === 'ExpiredIteratorException') {
          await this.initializeShard(shardId);
        }
      }

      // Reset backoff on successful poll
      this.shardBackoff.set(shardId, this.BASE_BACKOFF_MS);
      this.scheduleNextPoll(shardId);
    };

    poll();
  }

  /**
   * Schedule the next poll for a shard
   * @param shardId The shard to poll
   * @param delayMs Optional delay override (used for throttle backoff)
   */
  private scheduleNextPoll(shardId: string, delayMs?: number): void {
    if (!this.isRunning) return;

    const delay = delayMs ?? this.config.pollIntervalMs;
    const timer = setTimeout(() => {
      this.startPolling(shardId);
    }, delay);

    this.pollTimers.set(shardId, timer);
  }

  /**
   * Stop the consumer
   */
  stop(): void {
    this.isRunning = false;

    // Clear all poll timers
    for (const timer of this.pollTimers.values()) {
      clearTimeout(timer);
    }
    this.pollTimers.clear();

    this.client.destroy();
    console.log('[KinesisConsumer] Stopped');
  }

  /**
   * Get current metrics
   */
  getMetrics(): typeof this.metrics {
    return { ...this.metrics };
  }
}
