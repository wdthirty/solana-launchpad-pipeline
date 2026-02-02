/**
 * Ably Batch Publisher
 *
 * Efficient message batching to stay under Ably's 50 msg/sec rate limit
 * while maintaining low latency for real-time updates.
 *
 * Features:
 * - Adaptive rate limiting based on current load
 * - Token bucket algorithm for guaranteed rate limiting
 * - Circuit breaker pattern for failure handling
 * - Automatic batching with configurable window
 */

import type * as Ably from 'ably';
import { getAblyServerClient, ABLY_CHANNELS, ABLY_EVENTS } from './config.js';
import type {
  TokenCreatedEvent,
  PriceUpdateEvent,
  BulkPriceUpdateEvent,
  TrendingTokensEvent,
} from './types.js';

/**
 * Batch publisher configuration
 */
interface BatchConfig {
  maxBatchWindowMs: number;
  maxBatchSize: number;
  maxMessagesPerSecond: number;
  enableLogging?: boolean;
}

const DEFAULT_CONFIG: BatchConfig = {
  maxBatchWindowMs: 100,
  maxBatchSize: 20,
  maxMessagesPerSecond: 45, // Stay under Ably's 50 msg/sec limit
  enableLogging: false,
};

/**
 * Batch queue for a channel
 */
interface ChannelBatch {
  channel: string;
  messages: Array<{ event: string; data: unknown }>;
  timer: NodeJS.Timeout | null;
  lastFlush: number;
}

/**
 * Adaptive rate limiter using token bucket algorithm
 */
class AdaptiveRateLimiter {
  private tokens: number;
  private lastRefill: number;
  private readonly maxTokens: number;
  private readonly refillRate: number;
  private recentPublishes: number[] = [];
  private readonly RATE_WINDOW_MS = 1000;

  constructor(maxPerSecond: number) {
    this.maxTokens = maxPerSecond;
    this.tokens = maxPerSecond;
    this.lastRefill = Date.now();
    this.refillRate = maxPerSecond / 1000;
  }

  tryConsume(): boolean {
    this.refill();
    if (this.tokens >= 1) {
      this.tokens -= 1;
      this.recordPublish();
      return true;
    }
    return false;
  }

  getWaitTime(): number {
    this.refill();
    if (this.tokens >= 1) return 0;
    const tokensNeeded = 1 - this.tokens;
    return Math.ceil(tokensNeeded / this.refillRate);
  }

  getCurrentLoadPercent(): number {
    this.cleanOldPublishes();
    return Math.min(100, (this.recentPublishes.length / this.maxTokens) * 100);
  }

  /**
   * Adaptive batch window based on current load
   * - Low load (<30%): 20ms (fast)
   * - Medium load (30-60%): 50ms
   * - High load (60-80%): 100ms
   * - Very high (>80%): 200ms (aggressive batching)
   */
  getRecommendedBatchWindowMs(): number {
    const loadPercent = this.getCurrentLoadPercent();
    if (loadPercent < 30) return 20;
    if (loadPercent < 60) return 50;
    if (loadPercent < 80) return 100;
    return 200;
  }

  private refill(): void {
    const now = Date.now();
    const elapsed = now - this.lastRefill;
    const tokensToAdd = elapsed * this.refillRate;
    this.tokens = Math.min(this.maxTokens, this.tokens + tokensToAdd);
    this.lastRefill = now;
  }

  private recordPublish(): void {
    this.recentPublishes.push(Date.now());
    this.cleanOldPublishes();
  }

  private cleanOldPublishes(): void {
    const cutoff = Date.now() - this.RATE_WINDOW_MS;
    this.recentPublishes = this.recentPublishes.filter(t => t > cutoff);
  }
}

/**
 * Batch statistics
 */
export interface BatchStats {
  totalMessages: number;
  totalPublishes: number;
  avgBatchSize: number;
  messagesSaved: number;
  savingsPercent: number;
  rateLimitedFlushes: number;
  droppedMessages: number;
}

/**
 * Ably Batch Publisher
 */
export class AblyBatchPublisher {
  private client: Ably.Rest | null = null;
  private isEnabled: boolean;
  private config: BatchConfig;
  private batches: Map<string, ChannelBatch> = new Map();
  private rateLimiters: Map<string, AdaptiveRateLimiter> = new Map();
  private initPromise: Promise<void> | null = null;

  // Stats
  private stats = {
    totalMessages: 0,
    totalPublishes: 0,
    rateLimitedFlushes: 0,
    droppedMessages: 0,
  };

  // Circuit breaker
  private circuitBreakerState: 'CLOSED' | 'OPEN' | 'HALF_OPEN' = 'CLOSED';
  private consecutiveFailures = 0;
  private lastFailureTime = 0;
  private readonly FAILURE_THRESHOLD = 3;
  private readonly RESET_TIMEOUT = 60000;
  private readonly MAX_QUEUE_SIZE = 1000;

  constructor(config?: Partial<BatchConfig>) {
    this.config = { ...DEFAULT_CONFIG, ...config };
    this.isEnabled = !!process.env.ABLY_API_KEY;

    if (!this.isEnabled) {
      console.log('[AblyBatchPublisher] Disabled (no API key)');
    }
  }

  private async init(): Promise<void> {
    if (this.client) return;

    if (!this.initPromise) {
      this.initPromise = (async () => {
        try {
          this.client = await getAblyServerClient();
        } catch (error) {
          this.isEnabled = false;
          throw error;
        }
      })();
    }

    return this.initPromise;
  }

  /**
   * Queue a message for batched publishing
   */
  private async queueMessage(
    channelName: string,
    eventName: string,
    data: unknown
  ): Promise<void> {
    if (!this.isEnabled) return;

    // Circuit breaker: Drop if OPEN
    if (this.circuitBreakerState === 'OPEN') {
      const timeSinceFailure = Date.now() - this.lastFailureTime;
      if (timeSinceFailure < this.RESET_TIMEOUT) {
        this.stats.droppedMessages++;
        return;
      }
      this.circuitBreakerState = 'HALF_OPEN';
    }

    try {
      await this.init();
      if (!this.client) return;

      this.stats.totalMessages++;

      let batch = this.batches.get(channelName);
      if (!batch) {
        batch = {
          channel: channelName,
          messages: [],
          timer: null,
          lastFlush: Date.now(),
        };
        this.batches.set(channelName, batch);
      }

      // Drop if queue too large
      if (batch.messages.length >= this.MAX_QUEUE_SIZE) {
        this.stats.droppedMessages++;
        return;
      }

      batch.messages.push({ event: eventName, data });

      // Get adaptive batch window
      const rateLimiter = this.getRateLimiter(channelName);
      const adaptiveBatchWindowMs = rateLimiter.getRecommendedBatchWindowMs();

      // Flush if batch full
      if (batch.messages.length >= this.config.maxBatchSize) {
        await this.flushBatch(channelName);
        return;
      }

      // Schedule flush
      if (!batch.timer) {
        batch.timer = setTimeout(
          () => this.flushBatch(channelName),
          adaptiveBatchWindowMs
        );
      }
    } catch (error) {
      console.error('[AblyBatchPublisher] Error queueing message:', error);
    }
  }

  private getRateLimiter(channelName: string): AdaptiveRateLimiter {
    let limiter = this.rateLimiters.get(channelName);
    if (!limiter) {
      limiter = new AdaptiveRateLimiter(this.config.maxMessagesPerSecond);
      this.rateLimiters.set(channelName, limiter);
    }
    return limiter;
  }

  /**
   * Flush pending messages for a channel
   */
  private async flushBatch(channelName: string): Promise<void> {
    const batch = this.batches.get(channelName);
    if (!batch || batch.messages.length === 0) return;

    if (batch.timer) {
      clearTimeout(batch.timer);
      batch.timer = null;
    }

    // Rate limit check
    const rateLimiter = this.getRateLimiter(channelName);
    if (!rateLimiter.tryConsume()) {
      const waitTime = rateLimiter.getWaitTime();
      this.stats.rateLimitedFlushes++;

      batch.timer = setTimeout(
        () => this.flushBatch(channelName),
        Math.max(waitTime, 20)
      );
      return;
    }

    try {
      const messagesToSend = batch.messages;
      batch.messages = [];
      batch.lastFlush = Date.now();

      const channel = this.client!.channels.get(channelName);

      // Single message: send directly
      if (messagesToSend.length === 1) {
        const msg = messagesToSend[0];
        await channel.publish(msg.event, msg.data);
        this.stats.totalPublishes++;
        return;
      }

      // Multiple messages: publish as array (single API call, separate events)
      await channel.publish(
        messagesToSend.map(msg => ({ name: msg.event, data: msg.data }))
      );

      this.stats.totalPublishes++;

      // Reset circuit breaker on success
      if (this.circuitBreakerState === 'HALF_OPEN') {
        this.circuitBreakerState = 'CLOSED';
        this.consecutiveFailures = 0;
      }
    } catch (error) {
      this.consecutiveFailures++;
      this.lastFailureTime = Date.now();

      if (this.consecutiveFailures >= this.FAILURE_THRESHOLD) {
        if (this.circuitBreakerState !== 'OPEN') {
          this.circuitBreakerState = 'OPEN';
          console.error(`[AblyBatchPublisher] Circuit breaker OPEN - failures: ${this.consecutiveFailures}`);
        }
        batch.messages = [];
      }

      console.error(`[AblyBatchPublisher] Error flushing ${channelName}:`, error);
    }
  }

  /**
   * Flush all pending batches (call during shutdown)
   */
  async flushAll(): Promise<void> {
    const promises: Promise<void>[] = [];
    for (const channelName of this.batches.keys()) {
      promises.push(this.flushBatch(channelName));
    }
    await Promise.all(promises);
  }

  // Public publish methods

  async publishTokenCreated(data: TokenCreatedEvent): Promise<void> {
    await this.queueMessage(
      ABLY_CHANNELS.TOKENS_NEWLY_CREATED,
      ABLY_EVENTS.TOKEN_CREATED,
      { ...data, timestamp: data.timestamp || Date.now() }
    );
  }

  async publishPriceUpdate(data: PriceUpdateEvent): Promise<void> {
    await this.queueMessage(
      ABLY_CHANNELS.TOKENS_PRICE_UPDATES,
      ABLY_EVENTS.PRICE_UPDATE,
      { ...data, timestamp: data.timestamp || Date.now() }
    );
  }

  async publishBulkPriceUpdate(updates: PriceUpdateEvent[]): Promise<void> {
    if (!this.isEnabled || updates.length === 0) return;

    try {
      await this.init();
      if (!this.client) return;

      const channel = this.client.channels.get(ABLY_CHANNELS.TOKENS_PRICE_UPDATES);
      const event: BulkPriceUpdateEvent = {
        updates,
        timestamp: Date.now(),
        count: updates.length,
      };

      await channel.publish(ABLY_EVENTS.BULK_PRICE_UPDATE, event);
      this.stats.totalPublishes++;
    } catch (error) {
      console.error('[AblyBatchPublisher] Error publishing bulk update:', error);
    }
  }

  async publishTrendingTokens(data: TrendingTokensEvent): Promise<void> {
    if (!this.isEnabled) return;

    try {
      await this.init();
      if (!this.client) return;

      const channel = this.client.channels.get(ABLY_CHANNELS.TOKENS_TRENDING);
      await channel.publish(ABLY_EVENTS.TRENDING_UPDATE, {
        ...data,
        timestamp: data.timestamp || Date.now(),
      });
      this.stats.totalPublishes++;
    } catch (error) {
      console.error('[AblyBatchPublisher] Error publishing trending:', error);
    }
  }

  async publishTokenUpdate(
    channelName: string,
    data: { address: string; updates: Record<string, unknown> }
  ): Promise<void> {
    await this.queueMessage(
      channelName,
      ABLY_EVENTS.TOKEN_UPDATED,
      { ...data, timestamp: Date.now() }
    );
  }

  async publishServiceStatus(
    service: string,
    status: 'online' | 'offline'
  ): Promise<void> {
    if (!this.isEnabled) return;

    try {
      await this.init();
      if (!this.client) return;

      const channel = this.client.channels.get(ABLY_CHANNELS.SYSTEM_STATUS);
      const event = status === 'online' ? ABLY_EVENTS.SERVICE_ONLINE : ABLY_EVENTS.SERVICE_OFFLINE;

      await channel.publish(event, {
        service,
        status,
        timestamp: Date.now(),
      });
      this.stats.totalPublishes++;
    } catch (error) {
      console.error('[AblyBatchPublisher] Error publishing status:', error);
    }
  }

  getStats(): BatchStats {
    const avgBatchSize = this.stats.totalPublishes > 0
      ? this.stats.totalMessages / this.stats.totalPublishes
      : 0;

    const messagesSaved = this.stats.totalMessages - this.stats.totalPublishes;
    const savingsPercent = this.stats.totalMessages > 0
      ? (messagesSaved / this.stats.totalMessages) * 100
      : 0;

    return {
      totalMessages: this.stats.totalMessages,
      totalPublishes: this.stats.totalPublishes,
      avgBatchSize,
      messagesSaved,
      savingsPercent,
      rateLimitedFlushes: this.stats.rateLimitedFlushes,
      droppedMessages: this.stats.droppedMessages,
    };
  }

  isPublishingEnabled(): boolean {
    return this.isEnabled;
  }
}

// Singleton instance
let batchPublisherInstance: AblyBatchPublisher | null = null;

export function getAblyBatchPublisher(): AblyBatchPublisher {
  if (!batchPublisherInstance) {
    batchPublisherInstance = new AblyBatchPublisher({
      enableLogging: process.env.ABLY_BATCH_LOGGING === 'true',
      maxBatchWindowMs: parseInt(process.env.ABLY_BATCH_WINDOW_MS || '50'),
      maxBatchSize: parseInt(process.env.ABLY_BATCH_SIZE || '10'),
      maxMessagesPerSecond: parseInt(process.env.ABLY_MAX_MESSAGES_PER_SEC || '45'),
    });
  }
  return batchPublisherInstance;
}

// Convenience functions
export const publishTokenCreatedBatched = (data: TokenCreatedEvent) =>
  getAblyBatchPublisher().publishTokenCreated(data);

export const publishPriceUpdateBatched = (data: PriceUpdateEvent) =>
  getAblyBatchPublisher().publishPriceUpdate(data);

export const publishBulkPriceUpdateBatched = (updates: PriceUpdateEvent[]) =>
  getAblyBatchPublisher().publishBulkPriceUpdate(updates);

export const publishTrendingTokensBatched = (data: TrendingTokensEvent) =>
  getAblyBatchPublisher().publishTrendingTokens(data);

export const publishServiceStatusBatched = (service: string, status: 'online' | 'offline') =>
  getAblyBatchPublisher().publishServiceStatus(service, status);

export const publishTokenUpdateBatched = (channelName: string, data: { address: string; updates: Record<string, unknown> }) =>
  getAblyBatchPublisher().publishTokenUpdate(channelName, data);

export const flushAllBatches = () =>
  getAblyBatchPublisher().flushAll();

export const getBatchStats = () =>
  getAblyBatchPublisher().getStats();
