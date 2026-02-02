/**
 * Configuration loader for supply-sync service
 */

export interface SupplySyncConfig {
  solana: {
    rpcUrl: string;
  };
  supabase: {
    url: string;
    serviceRoleKey: string;
  };
  redis: {
    url: string;
    token: string;
  };
  ably: {
    apiKey: string;
  };
  syncIntervalMs: number;
  batchSize: number;
}

export function loadConfig(): SupplySyncConfig {
  const requiredEnvVars = [
    'NEXT_PUBLIC_SOLANA_RPC_URL',
    'NEXT_PUBLIC_SUPABASE_URL',
    'SUPABASE_SERVICE_ROLE_KEY',
    'UPSTASH_REDIS_REST_URL',
    'UPSTASH_REDIS_REST_TOKEN',
    'ABLY_API_KEY',
  ];

  for (const envVar of requiredEnvVars) {
    if (!process.env[envVar]) {
      throw new Error(`Missing required environment variable: ${envVar}`);
    }
  }

  return {
    solana: {
      rpcUrl: process.env.NEXT_PUBLIC_SOLANA_RPC_URL!,
    },
    supabase: {
      url: process.env.NEXT_PUBLIC_SUPABASE_URL!,
      serviceRoleKey: process.env.SUPABASE_SERVICE_ROLE_KEY!,
    },
    redis: {
      url: process.env.UPSTASH_REDIS_REST_URL!,
      token: process.env.UPSTASH_REDIS_REST_TOKEN!,
    },
    ably: {
      apiKey: process.env.ABLY_API_KEY!,
    },
    // Sync every 15 minutes (configurable)
    syncIntervalMs: parseInt(process.env.SYNC_INTERVAL_MS || '900000'),
    // Batch size for RPC calls (max 100 for getMultipleAccountsInfo)
    batchSize: parseInt(process.env.BATCH_SIZE || '100'),
  };
}
