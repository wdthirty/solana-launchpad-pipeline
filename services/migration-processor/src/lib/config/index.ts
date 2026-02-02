/**
 * Centralized configuration management
 * All magic numbers and environment variables in one place
 */

export interface RedisConfig {
  url: string;
  token: string;
}

export interface AblyConfig {
  apiKey: string;
  batchWindowMs: number;
  batchSize: number;
  maxMessagesPerSecond: number;
}

export interface SolanaConfig {
  rpcUrl: string;
  heliusApiKey: string;
}

export interface SupabaseConfig {
  url: string;
  serviceRoleKey: string;
}

export interface CacheConfig {
  /** Token stats TTL in seconds */
  tokenStatsTtl: number;
  /** Token metadata TTL in seconds */
  tokenMetadataTtl: number;
  /** Supply cache TTL in seconds */
  supplyTtl: number;
  /** API response cache TTL in seconds */
  apiResponseTtl: number;
  /** Featured tokens cache TTL in seconds */
  featuredTtl: number;
  /** Search results cache TTL in seconds */
  searchTtl: number;
}

export interface ProcessingConfig {
  /** Dedup window for swaps in milliseconds */
  swapDedupWindowMs: number;
  /** Dedup window for migrations in milliseconds */
  migrationDedupWindowMs: number;
  /** Fee batch flush interval in milliseconds */
  feeBatchFlushIntervalMs: number;
  /** DB write debounce in milliseconds */
  dbWriteDebounceMs: number;
  /** Cleanup interval (every N operations) */
  cleanupInterval: number;
}

export interface Config {
  redis: RedisConfig;
  ably: AblyConfig;
  solana: SolanaConfig;
  supabase: SupabaseConfig;
  cache: CacheConfig;
  processing: ProcessingConfig;
  isProduction: boolean;
}

function requireEnv(name: string): string {
  const value = process.env[name];
  if (!value) {
    throw new Error(`Missing required environment variable: ${name}`);
  }
  return value;
}

function optionalEnv(name: string, defaultValue: string): string {
  return process.env[name] || defaultValue;
}

function optionalEnvInt(name: string, defaultValue: number): number {
  const value = process.env[name];
  return value ? parseInt(value, 10) : defaultValue;
}

/**
 * Load configuration from environment variables
 * All defaults are documented and configurable
 */
export function loadConfig(): Config {
  return {
    redis: {
      url: requireEnv('UPSTASH_REDIS_REST_URL'),
      token: requireEnv('UPSTASH_REDIS_REST_TOKEN'),
    },
    ably: {
      apiKey: optionalEnv('ABLY_API_KEY', ''),  // Optional - only needed for services using Ably
      batchWindowMs: optionalEnvInt('ABLY_BATCH_WINDOW_MS', 50),
      batchSize: optionalEnvInt('ABLY_BATCH_SIZE', 10),
      maxMessagesPerSecond: optionalEnvInt('ABLY_MAX_MESSAGES_PER_SEC', 45),
    },
    solana: {
      rpcUrl: optionalEnv('NEXT_PUBLIC_SOLANA_RPC_URL', 'https://api.mainnet-beta.solana.com'),
      heliusApiKey: optionalEnv('HELIUS_API_KEY', ''),
    },
    supabase: {
      url: requireEnv('SUPABASE_URL'),
      serviceRoleKey: requireEnv('SUPABASE_SERVICE_ROLE_KEY'),
    },
    cache: {
      tokenStatsTtl: optionalEnvInt('CACHE_TOKEN_STATS_TTL', 300),        // 5 minutes
      tokenMetadataTtl: optionalEnvInt('CACHE_TOKEN_METADATA_TTL', 300),  // 5 minutes
      supplyTtl: optionalEnvInt('CACHE_SUPPLY_TTL', 86400),               // 24 hours
      apiResponseTtl: optionalEnvInt('CACHE_API_RESPONSE_TTL', 30),       // 30 seconds
      featuredTtl: optionalEnvInt('CACHE_FEATURED_TTL', 15),              // 15 seconds
      searchTtl: optionalEnvInt('CACHE_SEARCH_TTL', 300),                 // 5 minutes
    },
    processing: {
      swapDedupWindowMs: optionalEnvInt('SWAP_DEDUP_WINDOW_MS', 30000),          // 30 seconds
      migrationDedupWindowMs: optionalEnvInt('MIGRATION_DEDUP_WINDOW_MS', 5000), // 5 seconds
      feeBatchFlushIntervalMs: optionalEnvInt('FEE_BATCH_FLUSH_INTERVAL_MS', 1000), // 1 second
      dbWriteDebounceMs: optionalEnvInt('DB_WRITE_DEBOUNCE_MS', 1000),           // 1 second
      cleanupInterval: optionalEnvInt('CLEANUP_INTERVAL', 100),                   // every 100 ops
    },
    isProduction: process.env.NODE_ENV === 'production',
  };
}

// Singleton config instance
let configInstance: Config | null = null;

export function getConfig(): Config {
  if (!configInstance) {
    configInstance = loadConfig();
  }
  return configInstance;
}

// For testing - allows resetting the config
export function resetConfig(): void {
  configInstance = null;
}
