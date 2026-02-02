/**
 * Kinesis Producer
 *
 * Batches and sends transactions to Kinesis streams.
 * Implements buffering and flush strategies for optimal throughput.
 */

import { KinesisClient, PutRecordsCommand, PutRecordsRequestEntry } from '@aws-sdk/client-kinesis';
import { ClassifiedTransaction, getStreamName } from './classifier.js';

export interface KinesisProducerConfig {
  region: string;
  /** Flush interval in milliseconds */
  flushIntervalMs: number;
  /** Max records per batch (Kinesis limit is 500) */
  maxBatchSize: number;
  /** Max batch size in bytes (Kinesis limit is 5MB) */
  maxBatchBytes: number;
}

interface StreamBuffer {
  records: PutRecordsRequestEntry[];
  bytes: number;
  lastFlush: number;
}

export class KinesisProducer {
  private client: KinesisClient;
  private config: KinesisProducerConfig;
  private buffers: Map<string, StreamBuffer> = new Map();
  private flushTimer: NodeJS.Timeout | null = null;

  // Metrics
  private metrics = {
    recordsSent: 0,
    recordsFailed: 0,
    batchesSent: 0,
    bytesSent: 0,
  };

  constructor(config: Partial<KinesisProducerConfig> = {}) {
    this.config = {
      region: config.region || process.env.AWS_REGION || 'us-east-1',
      flushIntervalMs: config.flushIntervalMs || 200,  // 200ms default
      maxBatchSize: config.maxBatchSize || 100,        // Stay well under 500 limit
      maxBatchBytes: config.maxBatchBytes || 4 * 1024 * 1024, // 4MB (under 5MB limit)
    };

    this.client = new KinesisClient({ region: this.config.region });

    // Initialize buffers for each stream (use env vars or defaults)
    const tokensStream = process.env.KINESIS_TOKENS_STREAM || 'meteora-tokens-dev';
    const swapsStream = process.env.KINESIS_SWAPS_STREAM || 'meteora-swaps-dev';
    const migrationsStream = process.env.KINESIS_MIGRATIONS_STREAM || 'meteora-migrations-dev';

    this.initBuffer(tokensStream);
    this.initBuffer(swapsStream);
    this.initBuffer(migrationsStream);

    console.log(`[KinesisProducer] Initialized with streams: ${tokensStream}, ${swapsStream}, ${migrationsStream}`);

    // Start periodic flush timer
    this.startFlushTimer();
  }

  private initBuffer(streamName: string): void {
    this.buffers.set(streamName, {
      records: [],
      bytes: 0,
      lastFlush: Date.now(),
    });
  }

  private startFlushTimer(): void {
    this.flushTimer = setInterval(() => {
      this.flushAllBuffers();
    }, this.config.flushIntervalMs);
  }

  /**
   * Add a classified transaction to the appropriate buffer
   */
  async addTransaction(tx: ClassifiedTransaction): Promise<void> {
    const streamName = getStreamName(tx.type);
    const buffer = this.buffers.get(streamName);

    if (!buffer) {
      throw new Error(`Unknown stream: ${streamName}`);
    }

    // Create Kinesis record
    // Use pool address or token address as partition key for ordering
    const partitionKey = tx.signature.substring(0, 32); // Use part of signature as partition key
    const record: PutRecordsRequestEntry = {
      Data: tx.data,
      PartitionKey: partitionKey,
    };

    const recordSize = tx.data.length + partitionKey.length;

    // Check if we need to flush before adding
    if (
      buffer.records.length >= this.config.maxBatchSize ||
      buffer.bytes + recordSize >= this.config.maxBatchBytes
    ) {
      await this.flushBuffer(streamName);
    }

    // Add to buffer
    buffer.records.push(record);
    buffer.bytes += recordSize;
  }

  /**
   * Flush a specific buffer to Kinesis
   */
  private async flushBuffer(streamName: string): Promise<void> {
    const buffer = this.buffers.get(streamName);
    if (!buffer || buffer.records.length === 0) return;

    const records = buffer.records;
    const bytes = buffer.bytes;

    // Reset buffer immediately
    buffer.records = [];
    buffer.bytes = 0;
    buffer.lastFlush = Date.now();

    try {
      const command = new PutRecordsCommand({
        StreamName: streamName,
        Records: records,
      });

      const response = await this.client.send(command);

      // Update metrics
      this.metrics.batchesSent++;
      this.metrics.bytesSent += bytes;

      if (response.FailedRecordCount && response.FailedRecordCount > 0) {
        this.metrics.recordsFailed += response.FailedRecordCount;
        this.metrics.recordsSent += records.length - response.FailedRecordCount;

        // Log failed records for retry logic
        console.error(`[KinesisProducer] ${response.FailedRecordCount}/${records.length} records failed for ${streamName}`);

        // TODO: Implement retry logic for failed records
        // For now, we just log and continue
      } else {
        this.metrics.recordsSent += records.length;
      }
    } catch (error) {
      this.metrics.recordsFailed += records.length;
      console.error(`[KinesisProducer] Failed to send batch to ${streamName}:`, error);

      // TODO: Implement dead-letter queue or retry logic
      throw error;
    }
  }

  /**
   * Flush all buffers
   */
  async flushAllBuffers(): Promise<void> {
    const flushPromises: Promise<void>[] = [];

    for (const streamName of this.buffers.keys()) {
      flushPromises.push(this.flushBuffer(streamName));
    }

    await Promise.all(flushPromises);
  }

  /**
   * Get current metrics
   */
  getMetrics(): typeof this.metrics {
    return { ...this.metrics };
  }

  /**
   * Get buffer sizes for monitoring
   */
  getBufferSizes(): Record<string, number> {
    const sizes: Record<string, number> = {};
    for (const [streamName, buffer] of this.buffers) {
      sizes[streamName] = buffer.records.length;
    }
    return sizes;
  }

  /**
   * Graceful shutdown - flush all buffers and stop timer
   */
  async shutdown(): Promise<void> {
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }

    await this.flushAllBuffers();
    this.client.destroy();
  }
}
