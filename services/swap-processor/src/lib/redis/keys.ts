/**
 * Redis key patterns - centralized to avoid typos and ensure consistency
 *
 * Key naming convention:
 * - Colons separate namespaces: `namespace:subnamespace:identifier`
 * - Use descriptive names over abbreviations
 * - Include TTL in comments for documentation
 */

export const REDIS_KEYS = {
  // Token current stats (Hash) - TTL: 5 minutes
  tokenStats: (address: string) => `token:${address}:stats`,

  // Token metadata (Hash) - TTL: 5 minutes
  // IMPROVEMENT: Shared across instances (was in-memory before)
  tokenMetadata: (address: string) => `token:${address}:meta`,

  // Volume counters
  volume24h: (address: string) => `token:${address}:volume:24h`,  // Hash - TTL: 24h
  volume1h: (address: string) => `token:${address}:volume:1h`,    // String - TTL: 1h

  // Price history (Sorted Set by timestamp) - TTL: 24 hours
  priceHistory: (address: string) => `token:${address}:price:history`,

  // Token supply cache - TTL: 24 hours
  supply: (address: string) => `token:${address}:supply`,

  // All-time high market cap (USD) - No TTL (permanent)
  athMarketCap: (address: string) => `token:${address}:ath:mcap`,

  // Token description cache (temporary during creation) - TTL: 10 minutes
  description: (address: string) => `token:${address}:description`,

  // Pool-to-token mapping - No TTL (permanent)
  poolToToken: (poolAddress: string) => `pool:${poolAddress}:token`,

  // Pool quote token type (SOL, USDC, or USD1) - No TTL (permanent)
  // Only set for non-SOL pools (SOL is default)
  poolQuoteToken: (poolAddress: string) => `pool:${poolAddress}:quote`,

  // Platform tokens set - No TTL (permanent)
  platformTokens: () => 'platform:tokens',

  // Active tokens set (for supply sync) - TTL: 1 hour
  activeTokens: () => 'tokens:active',

  // Unique traders using HyperLogLog - TTL: window duration
  uniqueTraders: (address: string, window: '1h' | '24h') =>
    `token:${address}:traders:${window}`,

  // Featured tokens ranked by score - TTL: 1 hour
  featuredRanked: () => 'tokens:featured:ranked',

  // === NEW: API Response Caching ===

  // Featured tokens API response - TTL: 15 seconds
  apiFeatured: (limit: number) => `api:tokens:featured:${limit}`,

  // New tokens API response - TTL: 30 seconds
  apiNewTokens: (page: number, limit: number) => `api:tokens:new:${page}:${limit}`,

  // Trending tokens API response - TTL: 30 seconds
  apiTrending: (page: number, limit: number) => `api:tokens:trending:${page}:${limit}`,

  // Single token full data - TTL: 60 seconds
  apiTokenFull: (address: string) => `api:token:${address}:full`,

  // Search results - TTL: 5 minutes
  searchCache: (queryHash: string) => `search:${queryHash}`,

  // === NEW: Deduplication (moved from in-memory) ===

  // Processed signatures for deduplication - TTL: window duration
  // IMPROVEMENT: Redis-based instead of in-memory Map
  processedSignature: (type: 'swap' | 'migration', signature: string) =>
    `dedup:${type}:${signature}`,

  // === NEW: Rate limiting ===

  // Rate limit counters - TTL: 1 second
  rateLimit: (key: string) => `ratelimit:${key}`,

} as const;

/**
 * TTL constants in seconds
 * Centralized for easy tuning
 */
export const REDIS_TTL = {
  TOKEN_STATS: 300,        // 5 minutes
  TOKEN_METADATA: 300,     // 5 minutes
  SUPPLY: 86400,           // 24 hours
  VOLUME_24H: 86400,       // 24 hours
  VOLUME_1H: 3600,         // 1 hour
  PRICE_HISTORY: 86400,    // 24 hours
  DESCRIPTION: 600,        // 10 minutes
  ACTIVE_TOKENS: 3600,     // 1 hour
  UNIQUE_TRADERS_1H: 3600, // 1 hour
  UNIQUE_TRADERS_24H: 86400, // 24 hours
  FEATURED: 3600,          // 1 hour

  // API cache TTLs (shorter for freshness)
  API_FEATURED: 15,        // 15 seconds
  API_NEW_TOKENS: 30,      // 30 seconds
  API_TRENDING: 30,        // 30 seconds
  API_TOKEN_FULL: 60,      // 1 minute
  SEARCH: 300,             // 5 minutes

  // Dedup TTLs
  DEDUP_SWAP: 30,          // 30 seconds
  DEDUP_MIGRATION: 5,      // 5 seconds
} as const;
