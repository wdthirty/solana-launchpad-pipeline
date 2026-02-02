/**
 * Migration Processor Service
 *
 * EC2 service that:
 * 1. Consumes migration transactions from Kinesis (meteora-migrations stream)
 * 2. Extracts token address and DAMM v2 pool from MIGRATION_DAMM_V2 instruction
 * 3. Marks token as migrated in Supabase (is_migrated = true, bonding_curve_progress = 100)
 * 4. Stores DAMM v2 pool address for swap processor to use
 * 5. Updates Redis pool-to-token mapping for DAMM v2 pool
 *
 * Architecture:
 * Kinesis (meteora-migrations) -> Consumer -> Parser -> Processor -> Supabase + Redis
 *
 * Key reference: /reference/lib/processors/migration-processor.ts
 *
 * MIGRATION_DAMM_V2 Account Indices (per Meteora DBC IDL):
 * - Index 0:  virtual_pool (DBC pool being migrated FROM)
 * - Index 4:  pool (DAMM v2 pool being created)
 * - Index 13: base_mint (token being migrated)
 */

import { createServer, IncomingMessage, ServerResponse } from 'http';
import { createClient } from '@supabase/supabase-js';
import {
  createRedisClient,
  RedisHelpers,
  loadConfig,
  METEORA_DBC_PROGRAM_ID,
  publishTokenUpdateBatched,
  recordMigrationsProcessed,
  recordErrors,
  flushMetrics,
  LeaderElection,
  GracefulShutdown,
  setupSignalHandlers,
  SHUTDOWN_PRIORITIES,
} from './lib/index.js';
import { KinesisConsumer, KinesisRecord } from './kinesis-consumer.js';

// CP_AMM (DAMM v2) program ID
const CP_AMM_PROGRAM_ID = 'cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG';

// CP_AMM instruction discriminators - sha256("global:instruction_name")[:8]
// We need to handle BOTH instruction types as migrations can use either
const INITIALIZE_POOL_DISCRIMINATOR = [95, 180, 10, 172, 84, 174, 232, 40];
const INITIALIZE_POOL_WITH_DYNAMIC_CONFIG_DISCRIMINATOR = [149, 82, 72, 197, 253, 252, 68, 15];

// Account indices differ between the two instructions:
// initialize_pool: pool=6, token_a_mint=8
// initialize_pool_with_dynamic_config: pool=7, token_a_mint=9
const CP_AMM_INDICES = {
  initializePool: { pool: 6, tokenAMint: 8 },
  initializePoolWithDynamicConfig: { pool: 7, tokenAMint: 9 },
};

// Account indices for MIGRATION_DAMM_V2 instruction per DBC IDL (fallback only)
const DBC_POOL_ACCOUNT_INDEX = 0;      // DBC virtual pool (source)

interface ServiceStats {
  recordsReceived: number;
  migrationsParsed: number;
  migrationsProcessed: number;
  migrationsSkipped: number;
  parseErrors: number;
  processErrors: number;
  startTime: number;
}

/**
 * Stream gateway payload format for migrations
 */
interface StreamGatewayPayload {
  slot: number;
  signature: string;
  success: boolean;
  accountKeys: string[];  // base58 addresses (already merged)
  instructions: Array<{
    programIndex: number;
    accountIndexes: number[];
    data: string;  // base64 encoded
  }>;
  innerInstructions: Array<{
    index: number;
    instructions: Array<{
      programIndex: number;
      accountIndexes: number[];
      data: string;
    }>;
  }>;
  logMessages?: string[];  // CPI logs for EvtPoolCreated parsing
}

/**
 * Parsed pool creation data from CP_AMM InitializePoolWithDynamicConfig instruction
 * This is the deterministic source for pool and token addresses
 */
interface CpAmmPoolCreationData {
  pool: string;       // DAMM v2 pool address
  tokenAMint: string; // Token being migrated (base token)
}

interface MigrationResult {
  tokenAddress: string;
  dbcPoolAddress: string;
  dammV2PoolAddress: string;
  txSignature: string;
}

class MigrationProcessorService {
  private consumer: KinesisConsumer;
  private supabase: ReturnType<typeof createClient>;
  private redis: ReturnType<typeof createRedisClient>;
  private redisHelpers: RedisHelpers;
  private stats: ServiceStats;
  private isRunning = false;
  private statsInterval: NodeJS.Timeout | null = null;
  private healthServer: ReturnType<typeof createServer> | null = null;
  private readonly healthPort = parseInt(process.env.HEALTH_PORT || '3003');

  // Deduplication: Track recently processed signatures
  // Per reference: 5 second window for migrations (shorter than swaps)
  private processedSignatures = new Map<string, number>();
  private readonly DEDUP_WINDOW_MS = 5000;

  constructor() {
    const config = loadConfig();

    // Initialize Kinesis consumer
    // NOTE: pollIntervalMs set to 2000ms to avoid Kinesis throttling
    // Migrations are very low-volume (~1-10/day), so 1 poll per 2 seconds is plenty fast
    // Kinesis allows max 5 GetRecords/sec per shard, but the SDK does 3 internal retries
    // which can consume the entire quota. With 2s poll interval:
    // - Success case: 0.5 calls/sec (well under limit)
    // - Worst case (3 retries): ~1.5 calls/sec (still under limit)
    this.consumer = new KinesisConsumer({
      streamName: process.env.KINESIS_MIGRATIONS_STREAM || 'meteora-migrations-dev',
      region: process.env.AWS_REGION || 'us-east-1',
      batchSize: 100,
      pollIntervalMs: 2000,
      onRecords: this.handleRecords.bind(this),
      onError: this.handleConsumerError.bind(this),
    });

    // Initialize Supabase client
    this.supabase = createClient(
      config.supabase.url,
      config.supabase.serviceRoleKey,
      {
        auth: {
          autoRefreshToken: false,
          persistSession: false,
        },
      }
    );

    // Initialize Redis client
    this.redis = createRedisClient({
      url: config.redis.url,
      token: config.redis.token,
    });
    this.redisHelpers = new RedisHelpers(this.redis);

    this.stats = {
      recordsReceived: 0,
      migrationsParsed: 0,
      migrationsProcessed: 0,
      migrationsSkipped: 0,
      parseErrors: 0,
      processErrors: 0,
      startTime: Date.now(),
    };
  }

  /**
   * Start the health check server
   */
  private startHealthServer(): Promise<void> {
    return new Promise((resolve) => {
      this.healthServer = createServer((req: IncomingMessage, res: ServerResponse) => {
        if (req.url === '/health' || req.url === '/') {
          const status = {
            status: this.isRunning ? 'healthy' : 'starting',
            uptime: Date.now() - this.stats.startTime,
            stats: this.stats,
          };
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(status));
        } else {
          res.writeHead(404);
          res.end('Not Found');
        }
      });

      this.healthServer.listen(this.healthPort, () => {
        console.log(`[MigrationProcessorService] Health server listening on port ${this.healthPort}`);
        resolve();
      });
    });
  }

  /**
   * Start the service
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Service is already running');
    }

    console.log('[MigrationProcessorService] Starting...');

    // Start health server first
    await this.startHealthServer();

    // Start Kinesis consumer
    await this.consumer.start();

    this.isRunning = true;

    // Start periodic stats logging
    this.statsInterval = setInterval(() => this.logStats(), 60000);

    console.log('[MigrationProcessorService] Started successfully');
  }

  /**
   * Handle batch of Kinesis records
   */
  private async handleRecords(records: KinesisRecord[]): Promise<void> {
    this.stats.recordsReceived += records.length;

    for (const record of records) {
      await this.processRecord(record);
    }
  }

  /**
   * Process a single Kinesis record
   */
  private async processRecord(record: KinesisRecord): Promise<void> {
    try {
      const payload = record.data.toString('utf-8');
      const txData = JSON.parse(payload) as StreamGatewayPayload;

      // Parse the migration
      const migrationResult = this.parseMigration(txData);
      if (!migrationResult) {
        return;
      }

      this.stats.migrationsParsed++;

      // Deduplication check
      const now = Date.now();
      if (this.processedSignatures.has(migrationResult.txSignature)) {
        this.stats.migrationsSkipped++;
        return;
      }

      // Clean up old signatures
      for (const [sig, timestamp] of this.processedSignatures.entries()) {
        if (now - timestamp > this.DEDUP_WINDOW_MS) {
          this.processedSignatures.delete(sig);
        }
      }
      this.processedSignatures.set(migrationResult.txSignature, now);

      console.log(`[MigrationProcessorService] Processing migration: ${migrationResult.tokenAddress.slice(0, 8)}...`);

      // Verify this is one of our platform tokens
      // IMPORTANT: For immediately migrated tokens (migration comes before token-processor adds to Redis),
      // we must check the DATABASE first, not Redis. Redis check is just a fast path.

      // Fast path: Check Redis first (instant, handles most cases)
      let isPlatformToken = await this.redisHelpers.isPlatformToken(migrationResult.tokenAddress);

      if (!isPlatformToken) {
        // Slow path: Token might not be in Redis yet (race condition with token-processor)
        // Try to find by token address in database directly
        const tokenByAddress = await this.findTokenByAddress(migrationResult.tokenAddress);

        if (tokenByAddress) {
          // Token exists in DB but not in Redis yet - this is a valid platform token
          isPlatformToken = true;
          console.log(`[MigrationProcessorService] Token found in DB but not Redis yet (immediate migration)`);

          // Add to Redis since token-processor hasn't done it yet
          await this.redisHelpers.addPlatformToken(migrationResult.tokenAddress);
        } else {
          // Not found by address, try by DBC pool (handles race condition where token creation
          // transaction hasn't been fully committed yet)
          const tokenByPool = await this.findTokenByDbcPool(migrationResult.dbcPoolAddress);
          if (!tokenByPool) {
            // Not our token
            console.log(`[MigrationProcessorService] Token not found in DB or by pool - skipping`);
            return;
          }
          // Update token address from pool lookup
          migrationResult.tokenAddress = tokenByPool.address;
          isPlatformToken = true;
        }
      }

      // Update database
      await this.markTokenMigrated(migrationResult);

      // Update Redis: Add DAMM v2 pool -> token mapping
      await this.redisHelpers.setPoolToToken(migrationResult.dammV2PoolAddress, migrationResult.tokenAddress);

      // Update Redis: Mark token as migrated in stats
      await this.updateRedisTokenStats(migrationResult.tokenAddress);

      // Publish to Ably for frontend real-time updates
      await this.publishMigrationToAbly(migrationResult.tokenAddress);

      this.stats.migrationsProcessed++;

      // Record CloudWatch metric
      recordMigrationsProcessed(1);

      console.log(`[MigrationProcessorService] MIGRATED ${migrationResult.tokenAddress.slice(0, 8)}... -> DAMM v2 pool: ${migrationResult.dammV2PoolAddress.slice(0, 8)}...`);

    } catch (error) {
      this.stats.processErrors++;
      recordErrors(1);
      console.error('[MigrationProcessorService] Error processing record:', error);
    }
  }

  /**
   * Parse migration from transaction data
   *
   * PRIMARY METHOD: Parse CP_AMM InitializePoolWithDynamicConfig inner instruction
   * This finds the inner instruction with the InitializePoolWithDynamicConfig discriminator
   * and extracts pool and tokenAMint from the instruction's account indexes
   *
   * Account indices per CP_AMM IDL:
   * - Index 7: pool - DAMM v2 pool address
   * - Index 9: token_a_mint - Token being migrated (base token)
   */
  private parseMigration(txData: StreamGatewayPayload): MigrationResult | null {
    try {
      if (!txData.success || !txData.accountKeys) {
        return null;
      }

      // PRIMARY: Parse InitializePoolWithDynamicConfig from inner instructions
      const cpAmmPoolCreation = this.parseCpAmmPoolCreationFromInnerInstructions(txData);

      if (cpAmmPoolCreation) {
        // Extract DBC pool from outer instruction accounts for database lookups (fallback)
        const dbcPoolAddress = this.extractDbcPoolFromInstructions(txData);

        console.log(`[MigrationProcessorService] Parsed CP_AMM pool creation: token=${cpAmmPoolCreation.tokenAMint.slice(0, 8)}..., pool=${cpAmmPoolCreation.pool.slice(0, 8)}...`);

        return {
          tokenAddress: cpAmmPoolCreation.tokenAMint,
          dbcPoolAddress: dbcPoolAddress || '',
          dammV2PoolAddress: cpAmmPoolCreation.pool,
          txSignature: txData.signature,
        };
      }

      // No InitializePoolWithDynamicConfig found - this transaction might not be a real migration
      // (could be ClaimPositionFee, WithdrawLeftover, etc. on a migrated pool)
      return null;
    } catch (error) {
      this.stats.parseErrors++;
      console.error('[MigrationProcessorService] Failed to parse migration:', error);
      return null;
    }
  }

  /**
   * Parse CP_AMM pool creation from inner instructions
   *
   * Finds the inner instruction where:
   * 1. Program is CP_AMM (cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG)
   * 2. Data starts with either InitializePool or InitializePoolWithDynamicConfig discriminator
   * 3. Extracts pool and tokenAMint from accountIndexes (indices differ per instruction type)
   *
   * Supports TWO instruction types:
   * - initialize_pool: pool=6, token_a_mint=8
   * - initialize_pool_with_dynamic_config: pool=7, token_a_mint=9
   */
  private parseCpAmmPoolCreationFromInnerInstructions(txData: StreamGatewayPayload): CpAmmPoolCreationData | null {
    const accountKeys = txData.accountKeys;
    const innerInstructions = txData.innerInstructions || [];

    // Search through all inner instruction groups
    for (const innerIxGroup of innerInstructions) {
      for (const ix of innerIxGroup.instructions) {
        // Check if this is a CP_AMM instruction
        const programId = accountKeys[ix.programIndex];
        if (programId !== CP_AMM_PROGRAM_ID) {
          continue;
        }

        // Decode instruction data and check discriminator
        try {
          const data = Buffer.from(ix.data, 'base64');
          if (data.length < 8) continue;

          const discriminator = Array.from(data.slice(0, 8));

          // Check which instruction type this is
          const isInitializePoolWithDynamicConfig = discriminator.every(
            (b, idx) => b === INITIALIZE_POOL_WITH_DYNAMIC_CONFIG_DISCRIMINATOR[idx]
          );
          const isInitializePool = discriminator.every(
            (b, idx) => b === INITIALIZE_POOL_DISCRIMINATOR[idx]
          );

          if (!isInitializePoolWithDynamicConfig && !isInitializePool) continue;

          // Get the correct indices based on instruction type
          const indices = isInitializePoolWithDynamicConfig
            ? CP_AMM_INDICES.initializePoolWithDynamicConfig
            : CP_AMM_INDICES.initializePool;

          const instructionName = isInitializePoolWithDynamicConfig
            ? 'InitializePoolWithDynamicConfig'
            : 'InitializePool';

          // Extract pool and tokenAMint from account indexes
          const ixAccounts = ix.accountIndexes || [];

          if (ixAccounts.length <= Math.max(indices.pool, indices.tokenAMint)) {
            console.log(`[MigrationProcessorService] ${instructionName} has insufficient accounts: ${ixAccounts.length}`);
            continue;
          }

          const poolTxIndex = ixAccounts[indices.pool];
          const tokenATxIndex = ixAccounts[indices.tokenAMint];

          const pool = accountKeys[poolTxIndex];
          const tokenAMint = accountKeys[tokenATxIndex];

          if (pool && tokenAMint) {
            console.log(`[MigrationProcessorService] Found ${instructionName}! pool=${pool.slice(0,8)}... tokenA=${tokenAMint.slice(0,8)}...`);
            return { pool, tokenAMint };
          }
        } catch (e) {
          // Invalid base64 or parsing error, continue to next instruction
          continue;
        }
      }
    }

    return null;
  }

  /**
   * Extract DBC pool address from instruction accounts (fallback for DB lookups)
   */
  private extractDbcPoolFromInstructions(txData: StreamGatewayPayload): string | null {
    const accountKeys = txData.accountKeys;
    const instructions = txData.instructions || [];

    for (const ix of instructions) {
      const programId = accountKeys[ix.programIndex];

      // Must be DBC program
      if (programId !== METEORA_DBC_PROGRAM_ID.toBase58()) {
        continue;
      }

      const ixAccounts = ix.accountIndexes || [];

      // Need at least 1 account for DBC pool
      if (ixAccounts.length < 1) {
        continue;
      }

      // DBC pool is at index 0
      const dbcPoolTxIndex = ixAccounts[DBC_POOL_ACCOUNT_INDEX];
      const dbcPoolAddress = accountKeys[dbcPoolTxIndex];

      if (dbcPoolAddress && dbcPoolAddress !== '11111111111111111111111111111111') {
        return dbcPoolAddress;
      }
    }

    return null;
  }

  /**
   * Calculate exponential backoff delay with jitter
   * Prevents thundering herd when multiple instances retry simultaneously
   */
  private calculateBackoffDelay(attempt: number, baseDelayMs: number = 500): number {
    // Exponential backoff: 500ms, 1000ms, 2000ms, 4000ms...
    const exponentialDelay = baseDelayMs * Math.pow(2, attempt - 1);
    // Add random jitter (0-500ms) to prevent synchronized retries
    const jitter = Math.random() * 500;
    // Cap at 10 seconds max delay
    return Math.min(exponentialDelay + jitter, 10000);
  }

  /**
   * Find token by token address in database with retry logic
   * Used for immediate migrations where token exists in DB but not yet in Redis
   * Uses exponential backoff with jitter to handle race conditions gracefully
   */
  private async findTokenByAddress(
    tokenAddress: string,
    maxRetries: number = 5
  ): Promise<{ address: string } | null> {
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
      try {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const { data } = await (this.supabase as any)
          .from('tokens')
          .select('address')
          .eq('address', tokenAddress)
          .limit(1);

        if (data && data.length > 0) {
          if (attempt > 1) {
            console.log(`[MigrationProcessorService] Found token by address on retry attempt ${attempt}`);
          }
          return data[0] as { address: string };
        }
      } catch (error) {
        console.error(`[MigrationProcessorService] Error finding token by address (attempt ${attempt}):`, error);
      }

      if (attempt < maxRetries) {
        const delay = this.calculateBackoffDelay(attempt);
        await new Promise(resolve => setTimeout(resolve, delay));
      }
    }

    return null;
  }

  /**
   * Find token by DBC pool address (handles race condition)
   * Uses exponential backoff with jitter to prevent database hammering
   */
  private async findTokenByDbcPool(
    poolAddress: string,
    maxRetries: number = 5
  ): Promise<{ address: string } | null> {
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
      // First try Redis (fast path)
      const tokenFromRedis = await this.redisHelpers.getTokenByPool(poolAddress);
      if (tokenFromRedis) {
        return { address: tokenFromRedis };
      }

      // Then try database
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const { data } = await (this.supabase as any)
        .from('tokens')
        .select('address')
        .eq('pool_address', poolAddress)
        .limit(1);

      if (data && data.length > 0) {
        if (attempt > 1) {
          console.log(`[MigrationProcessorService] Found token on retry attempt ${attempt}`);
        }
        return data[0] as { address: string };
      }

      if (attempt < maxRetries) {
        const delay = this.calculateBackoffDelay(attempt);
        await new Promise(resolve => setTimeout(resolve, delay));
      }
    }

    return null;
  }

  /**
   * Mark token as migrated in database
   */
  private async markTokenMigrated(migration: MigrationResult): Promise<void> {
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    const { error } = await (this.supabase as any)
      .from('tokens')
      .update({
        is_migrated: true,
        bonding_curve_progress: 100,
        damm_v2_pool_address: migration.dammV2PoolAddress,
      })
      .eq('address', migration.tokenAddress);

    if (error) {
      throw new Error(`Failed to mark token migrated: ${error.message}`);
    }
  }

  /**
   * Update Redis token stats to reflect migration
   */
  private async updateRedisTokenStats(tokenAddress: string): Promise<void> {
    try {
      const key = `token:${tokenAddress}:stats`;

      // Check if key exists
      const exists = await this.redis.exists(key);
      if (exists) {
        await this.redis.hset(key, {
          is_migrated: 'true',
          bonding_curve_progress: '100',
        });
      }
    } catch (error) {
      // Non-critical
      console.error('[MigrationProcessorService] Error updating Redis stats:', error);
    }
  }

  /**
   * Publish migration event to Ably for frontend real-time updates
   * This is the ONLY place is_migrated should be set - not in swap-processor
   */
  private async publishMigrationToAbly(tokenAddress: string): Promise<void> {
    try {
      await publishTokenUpdateBatched('tokens:updates', {
        address: tokenAddress,
        updates: {
          is_migrated: true,
          bonding_curve_progress: 100,
        },
      });
    } catch (error) {
      // Non-critical - don't fail migration processing
      console.error('[MigrationProcessorService] Error publishing to Ably:', error);
    }
  }

  /**
   * Handle consumer errors
   */
  private handleConsumerError(error: Error): void {
    console.error('[MigrationProcessorService] Kinesis consumer error:', error);
  }

  /**
   * Log periodic stats
   */
  private logStats(): void {
    const uptimeMs = Date.now() - this.stats.startTime;
    const uptimeMin = Math.floor(uptimeMs / 60000);

    console.log(
      `[MigrationProcessorService] Stats | Uptime: ${uptimeMin}m | ` +
      `Records: ${this.stats.recordsReceived} | ` +
      `Parsed: ${this.stats.migrationsParsed} | ` +
      `Processed: ${this.stats.migrationsProcessed} | ` +
      `Skipped: ${this.stats.migrationsSkipped} | ` +
      `Errors: ${this.stats.parseErrors + this.stats.processErrors}`
    );
  }

  /**
   * Stop the service
   */
  async stop(): Promise<void> {
    console.log('[MigrationProcessorService] Stopping...');

    if (this.statsInterval) {
      clearInterval(this.statsInterval);
      this.statsInterval = null;
    }

    this.consumer.stop();

    if (this.healthServer) {
      this.healthServer.close();
      this.healthServer = null;
    }

    // Flush any pending CloudWatch metrics
    await flushMetrics();

    this.isRunning = false;
    console.log('[MigrationProcessorService] Stopped');
  }

  getStats() {
    return {
      service: this.stats,
      consumer: this.consumer.getMetrics(),
    };
  }
}

/**
 * Main entry point with Leader Election for Zero-Downtime Deployments
 */
async function main(): Promise<void> {
  console.log('[MigrationProcessor] Starting with zero-downtime deployment support...');

  // Initialize config and Redis early (needed for leader election)
  const config = loadConfig();
  const redis = createRedisClient({
    url: config.redis.url,
    token: config.redis.token,
  });

  // Initialize leader election
  const leaderElection = new LeaderElection({
    serviceName: 'migration-processor',
    redis,
    lockTtlSeconds: 30,
    heartbeatIntervalMs: 10000,
    maxWaitMs: 300000,
    onLeadershipLost: () => {
      console.error('[MigrationProcessor] CRITICAL: Lost leadership unexpectedly!');
      process.exit(1);
    },
  });

  // Wait for leadership before starting
  console.log('[MigrationProcessor] Waiting for leadership...');
  const acquired = await leaderElection.waitForLeadership();

  if (!acquired) {
    console.error('[MigrationProcessor] Failed to acquire leadership within timeout. Exiting...');
    process.exit(1);
  }

  console.log('[MigrationProcessor] Leadership acquired! Starting service...');

  // Now create and start the service
  const service = new MigrationProcessorService();

  // Setup graceful shutdown
  const gracefulShutdown = new GracefulShutdown({
    totalTimeoutMs: 60000,
    enableLogging: true,
  });

  gracefulShutdown.register({
    name: 'Release leadership',
    priority: SHUTDOWN_PRIORITIES.RELEASE_LEADERSHIP,
    handler: async () => {
      await leaderElection.releaseLock();
    },
  });

  gracefulShutdown.register({
    name: 'Stop service',
    priority: SHUTDOWN_PRIORITIES.FLUSH_WRITES,
    handler: async () => {
      await service.stop();
    },
  });

  // Setup signal handlers
  setupSignalHandlers(gracefulShutdown, true);

  try {
    await service.start();
    console.log('[MigrationProcessor] Service started successfully with leader election');
  } catch (error) {
    console.error('Failed to start Migration Processor Service:', error);
    await leaderElection.releaseLock();
    process.exit(1);
  }
}

main();
