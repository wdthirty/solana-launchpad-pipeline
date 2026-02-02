/**
 * Redis client for supply-sync service
 */

import { Redis } from '@upstash/redis';

export interface RedisConfig {
  url: string;
  token: string;
}

export function createRedisClient(config: RedisConfig) {
  return new Redis({
    url: config.url,
    token: config.token,
  });
}

// Redis key patterns (must match swap-processor keys)
export const REDIS_KEYS = {
  activeTokens: () => 'tokens:active',
  supply: (address: string) => `token:${address}:supply`,
  tokenStats: (address: string) => `token:${address}:stats`,
  athMarketCap: (address: string) => `token:${address}:ath:mcap`,
};

// Redis TTLs in seconds
export const REDIS_TTL = {
  SUPPLY: 86400, // 24 hours
};
