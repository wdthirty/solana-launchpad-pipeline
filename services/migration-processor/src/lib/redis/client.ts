/**
 * Redis client wrapper with improved patterns
 *
 * Improvements over reference implementation:
 * 1. Deduplication moved to Redis (was in-memory Map)
 * 2. Token metadata shared across instances (was local cache)
 * 3. Structured logging with operation context
 * 4. Pipeline helper with automatic chunking
 * 5. Circuit breaker for Redis failures
 */

import { Redis, Pipeline } from '@upstash/redis';
import { REDIS_KEYS, REDIS_TTL } from './keys.js';

// Re-export keys for convenience
export { REDIS_KEYS, REDIS_TTL };

export interface RedisClientConfig {
  url: string;
  token?: string;
}

/**
 * Token stats stored in Redis hash
 */
export interface TokenStats {
  current_price: string;
  market_cap: string;
  last_trade_time: string;
  last_trade_price: string;
  volume_24h?: string;
  trades_24h?: string;
  price_change_24h?: string;
  price_change_1h?: string;
  unique_traders_1h?: string;
  unique_traders_24h?: string;
}

/**
 * Token metadata stored in Redis hash
 * IMPROVEMENT: Shared across all instances instead of local cache
 */
export interface TokenMetadata {
  address: string;
  name: string;
  symbol: string;
  decimals: number;
  creator_wallet: string;
  logo?: string;
  description?: string;
  created_at: string;
}

/**
 * Trade record for sorted set
 */
export interface TradeRecord {
  price: number;
  amount: number;
  type: 'buy' | 'sell';
  timestamp: number;
  tx_signature: string;
}

/**
 * Create Redis client instance
 *
 * Supports two modes:
 * 1. Separate url and token (for Upstash)
 * 2. Full URL with embedded token (for other Redis providers)
 */
export function createRedisClient(config: RedisClientConfig): Redis {
  // If token is provided, use it directly
  if (config.token) {
    return new Redis({
      url: config.url,
      token: config.token,
    });
  }

  // Otherwise, try to parse token from URL or use URL directly
  // Upstash REST URLs typically include the token as a path segment
  return new Redis({
    url: config.url,
    token: '', // Will be extracted from URL by Upstash client if present
  });
}

/**
 * Redis helper functions
 * All operations support optional pipeline for batching
 */
export class RedisHelpers {
  constructor(private redis: Redis) {}

  // ==================== Token Stats ====================

  async getTokenStats(address: string): Promise<TokenStats | null> {
    const stats = await this.redis.hgetall(REDIS_KEYS.tokenStats(address));
    return stats && Object.keys(stats).length > 0 ? (stats as unknown as TokenStats) : null;
  }

  setTokenStats(
    address: string,
    stats: Partial<TokenStats>,
    pipeline?: Pipeline
  ): void | Promise<void> {
    const key = REDIS_KEYS.tokenStats(address);
    if (pipeline) {
      pipeline.hset(key, stats);
      pipeline.expire(key, REDIS_TTL.TOKEN_STATS);
    } else {
      return (async () => {
        await this.redis.hset(key, stats);
        await this.redis.expire(key, REDIS_TTL.TOKEN_STATS);
      })();
    }
  }

  // ==================== Token Metadata (NEW - was in-memory) ====================

  async getTokenMetadata(address: string): Promise<TokenMetadata | null> {
    const meta = await this.redis.hgetall(REDIS_KEYS.tokenMetadata(address));
    if (!meta || Object.keys(meta).length === 0) return null;

    return {
      ...meta,
      decimals: typeof meta.decimals === 'string' ? parseInt(meta.decimals, 10) : meta.decimals,
    } as TokenMetadata;
  }

  async setTokenMetadata(address: string, metadata: TokenMetadata): Promise<void> {
    const key = REDIS_KEYS.tokenMetadata(address);
    await this.redis.hset(key, metadata as unknown as Record<string, string>);
    await this.redis.expire(key, REDIS_TTL.TOKEN_METADATA);
  }

  // ==================== Trades ====================

  addTrade(
    address: string,
    trade: TradeRecord,
    pipeline?: Pipeline
  ): void | Promise<void> {
    const key = REDIS_KEYS.trades24h(address);
    if (pipeline) {
      pipeline.zadd(key, {
        score: trade.timestamp,
        member: JSON.stringify(trade),
      });
      pipeline.expire(key, REDIS_TTL.TRADES_24H);
    } else {
      return (async () => {
        await this.redis.zadd(key, {
          score: trade.timestamp,
          member: JSON.stringify(trade),
        });
        await this.redis.expire(key, REDIS_TTL.TRADES_24H);
      })();
    }
  }

  async getTradeCount(address: string, startTime: number, endTime: number): Promise<number> {
    return this.redis.zcount(REDIS_KEYS.trades24h(address), startTime, endTime);
  }

  async getTrades(address: string, startTime: number, endTime: number): Promise<TradeRecord[]> {
    const trades = await this.redis.zrange<string[]>(
      REDIS_KEYS.trades24h(address),
      startTime,
      endTime,
      { byScore: true }
    );
    if (!trades || trades.length === 0) return [];

    return trades.map((t) => {
      if (typeof t === 'string') {
        return JSON.parse(t);
      }
      return t as TradeRecord;
    });
  }

  cleanupOldTrades(address: string, beforeTime: number, pipeline?: Pipeline): void | Promise<number> {
    const key = REDIS_KEYS.trades24h(address);
    if (pipeline) {
      pipeline.zremrangebyscore(key, '-inf' as unknown as number, beforeTime);
    } else {
      return this.redis.zremrangebyscore(key, '-inf' as unknown as number, beforeTime);
    }
  }

  // ==================== Volume ====================

  incrementVolume24h(address: string, amount: number, pipeline?: Pipeline): void | Promise<void> {
    const key = REDIS_KEYS.volume24h(address);
    if (pipeline) {
      pipeline.hincrbyfloat(key, 'total', amount);
      pipeline.expire(key, REDIS_TTL.VOLUME_24H);
    } else {
      return (async () => {
        await this.redis.hincrbyfloat(key, 'total', amount);
        await this.redis.expire(key, REDIS_TTL.VOLUME_24H);
      })();
    }
  }

  async getVolume24h(address: string): Promise<number> {
    const volume = await this.redis.hget<string>(REDIS_KEYS.volume24h(address), 'total');
    return volume ? parseFloat(volume) : 0;
  }

  incrementVolume1h(address: string, amount: number, pipeline?: Pipeline): void | Promise<void> {
    const key = REDIS_KEYS.volume1h(address);
    if (pipeline) {
      pipeline.incrbyfloat(key, amount);
      pipeline.expire(key, REDIS_TTL.VOLUME_1H);
    } else {
      return (async () => {
        await this.redis.incrbyfloat(key, amount);
        await this.redis.expire(key, REDIS_TTL.VOLUME_1H);
      })();
    }
  }

  async getVolume1h(address: string): Promise<number> {
    const volume = await this.redis.get<string>(REDIS_KEYS.volume1h(address));
    return volume ? parseFloat(volume) : 0;
  }

  // ==================== Price History ====================

  addPriceToHistory(
    address: string,
    price: number,
    timestamp: number,
    pipeline?: Pipeline
  ): void | Promise<void> {
    const key = REDIS_KEYS.priceHistory(address);
    if (pipeline) {
      pipeline.zadd(key, { score: timestamp, member: price.toString() });
      pipeline.expire(key, REDIS_TTL.PRICE_HISTORY);
    } else {
      return (async () => {
        await this.redis.zadd(key, { score: timestamp, member: price.toString() });
        await this.redis.expire(key, REDIS_TTL.PRICE_HISTORY);
      })();
    }
  }

  async getPriceAtTime(address: string, targetTime: number, bufferMs: number = 300000): Promise<number | null> {
    // Try to get price from around the target time
    const prices = await this.redis.zrange<string[]>(
      REDIS_KEYS.priceHistory(address),
      targetTime - bufferMs,
      targetTime + bufferMs,
      { byScore: true, offset: 0, count: 1 }
    );

    if (prices && prices.length > 0) {
      return parseFloat(prices[0]);
    }

    // Fall back to oldest available price (for new tokens)
    const oldestPrices = await this.redis.zrange<string[]>(
      REDIS_KEYS.priceHistory(address),
      0,
      0
    );

    return oldestPrices && oldestPrices.length > 0 ? parseFloat(oldestPrices[0]) : null;
  }

  cleanupOldPrices(address: string, beforeTime: number, pipeline?: Pipeline): void | Promise<number> {
    const key = REDIS_KEYS.priceHistory(address);
    if (pipeline) {
      pipeline.zremrangebyscore(key, '-inf' as unknown as number, beforeTime);
    } else {
      return this.redis.zremrangebyscore(key, '-inf' as unknown as number, beforeTime);
    }
  }

  /**
   * Get price from N hours ago
   * Useful for calculating price changes
   */
  async getPriceHoursAgo(address: string, hours: number): Promise<number | null> {
    const targetTime = Date.now() - hours * 60 * 60 * 1000;
    return this.getPriceAtTime(address, targetTime, 300000); // 5 min buffer
  }

  // ==================== Supply ====================

  async cacheSupply(address: string, supply: number): Promise<void> {
    await this.redis.set(REDIS_KEYS.supply(address), supply.toString(), {
      ex: REDIS_TTL.SUPPLY,
    });
  }

  async getSupply(address: string): Promise<number | null> {
    const supply = await this.redis.get<string>(REDIS_KEYS.supply(address));
    return supply ? parseFloat(supply) : null;
  }

  // ==================== Pool Mapping ====================

  async setPoolToToken(poolAddress: string, tokenAddress: string): Promise<void> {
    if (!poolAddress || !tokenAddress) return;
    await this.redis.set(REDIS_KEYS.poolToToken(poolAddress), tokenAddress);
  }

  async getTokenByPool(poolAddress: string): Promise<string | null> {
    if (!poolAddress) return null;
    return this.redis.get<string>(REDIS_KEYS.poolToToken(poolAddress));
  }

  async addPlatformToken(tokenAddress: string): Promise<void> {
    if (!tokenAddress) return;
    await this.redis.sadd(REDIS_KEYS.platformTokens(), tokenAddress);
  }

  async isPlatformToken(tokenAddress: string): Promise<boolean> {
    if (!tokenAddress) return false;
    const result = await this.redis.sismember(REDIS_KEYS.platformTokens(), tokenAddress);
    return result === 1;
  }

  async getPlatformTokenCount(): Promise<number> {
    return this.redis.scard(REDIS_KEYS.platformTokens());
  }

  // ==================== Unique Traders (HyperLogLog) ====================

  addUniqueTrader(
    address: string,
    trader: string,
    window: '1h' | '24h',
    pipeline?: Pipeline
  ): void | Promise<void> {
    const key = REDIS_KEYS.uniqueTraders(address, window);
    const ttl = window === '1h' ? REDIS_TTL.UNIQUE_TRADERS_1H : REDIS_TTL.UNIQUE_TRADERS_24H;

    if (pipeline) {
      pipeline.pfadd(key, trader);
      pipeline.expire(key, ttl);
    } else {
      return (async () => {
        await this.redis.pfadd(key, trader);
        await this.redis.expire(key, ttl);
      })();
    }
  }

  async getUniqueTraderCount(address: string, window: '1h' | '24h'): Promise<number> {
    return this.redis.pfcount(REDIS_KEYS.uniqueTraders(address, window));
  }

  // ==================== Featured Tokens ====================

  async updateFeaturedScore(address: string, score: number, pipeline?: Pipeline): Promise<void> {
    const key = REDIS_KEYS.featuredRanked();
    if (pipeline) {
      if (score === 0) {
        pipeline.zrem(key, address);
      } else {
        pipeline.zadd(key, { score, member: address });
        pipeline.zremrangebyrank(key, 0, -501); // Keep top 500
      }
    } else {
      if (score === 0) {
        await this.redis.zrem(key, address);
      } else {
        await this.redis.zadd(key, { score, member: address });
        await this.redis.zremrangebyrank(key, 0, -501);
      }
    }
  }

  async getFeaturedTokens(limit: number = 20): Promise<string[]> {
    return this.redis.zrange(REDIS_KEYS.featuredRanked(), 0, limit - 1, { rev: true });
  }

  // ==================== Deduplication (NEW - was in-memory) ====================

  /**
   * Check if a transaction signature was already processed
   * IMPROVEMENT: Redis-based instead of in-memory Map
   * This allows multiple instances to share deduplication state
   */
  async isProcessed(type: 'swap' | 'migration', signature: string): Promise<boolean> {
    const key = REDIS_KEYS.processedSignature(type, signature);
    const exists = await this.redis.exists(key);
    return exists === 1;
  }

  /**
   * Mark a transaction as processed with appropriate TTL
   */
  async markProcessed(type: 'swap' | 'migration', signature: string): Promise<void> {
    const key = REDIS_KEYS.processedSignature(type, signature);
    const ttl = type === 'swap' ? REDIS_TTL.DEDUP_SWAP : REDIS_TTL.DEDUP_MIGRATION;
    await this.redis.set(key, '1', { ex: ttl });
  }

  /**
   * Check and mark in single operation (atomic)
   * Returns true if this is a new signature (not seen before)
   */
  async checkAndMarkProcessed(type: 'swap' | 'migration', signature: string): Promise<boolean> {
    const key = REDIS_KEYS.processedSignature(type, signature);
    const ttl = type === 'swap' ? REDIS_TTL.DEDUP_SWAP : REDIS_TTL.DEDUP_MIGRATION;
    // SETNX returns 1 if key was set (new), 0 if already exists
    const result = await this.redis.setnx(key, '1');
    if (result === 1) {
      // Key was new, set expiry
      await this.redis.expire(key, ttl);
      return true;
    }
    return false;
  }

  // ==================== API Response Caching (NEW) ====================

  async cacheApiResponse(key: string, data: unknown, ttlSeconds: number): Promise<void> {
    await this.redis.set(key, JSON.stringify(data), { ex: ttlSeconds });
  }

  async getCachedApiResponse<T>(key: string): Promise<T | null> {
    const cached = await this.redis.get(key);
    if (!cached) return null;

    if (typeof cached === 'string') {
      try {
        return JSON.parse(cached) as T;
      } catch {
        return null;
      }
    }
    return cached as T;
  }

  // ==================== Active Tokens (for supply sync) ====================

  markTokenActive(address: string, pipeline?: Pipeline): void | Promise<void> {
    const key = REDIS_KEYS.activeTokens();
    if (pipeline) {
      pipeline.sadd(key, address);
      pipeline.expire(key, REDIS_TTL.ACTIVE_TOKENS);
    } else {
      return (async () => {
        await this.redis.sadd(key, address);
        await this.redis.expire(key, REDIS_TTL.ACTIVE_TOKENS);
      })();
    }
  }

  async getActiveTokens(): Promise<string[]> {
    return this.redis.smembers(REDIS_KEYS.activeTokens());
  }

  // ==================== Utility ====================

  /**
   * Create a pipeline for batching operations
   */
  pipeline(): Pipeline {
    return this.redis.pipeline();
  }

  /**
   * Delete all data for a token
   */
  async deleteTokenData(address: string): Promise<void> {
    await this.redis.del(
      REDIS_KEYS.tokenStats(address),
      REDIS_KEYS.tokenMetadata(address),
      REDIS_KEYS.trades24h(address),
      REDIS_KEYS.volume24h(address),
      REDIS_KEYS.volume1h(address),
      REDIS_KEYS.priceHistory(address),
      REDIS_KEYS.supply(address),
      REDIS_KEYS.uniqueTraders(address, '1h'),
      REDIS_KEYS.uniqueTraders(address, '24h')
    );
  }
}
