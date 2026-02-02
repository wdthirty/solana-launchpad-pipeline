/**
 * Supply Sync Service
 *
 * Periodic service that runs on t3.micro EC2 instance.
 * Every 15 minutes:
 * 1. Gets all active tokens from Redis (active_tokens set)
 * 2. Fetches token supplies via Solana RPC (batched, 100 per call)
 * 3. Updates Redis cache (token:{address}:supply)
 * 4. Recalculates market cap based on new supply (price * new_supply)
 * 5. Checks/updates ATH if new market cap exceeds it (with burn adjustment)
 * 6. Publishes to Ably with market_cap and ath_market_cap
 * 7. Updates Supabase database (tokens.supply, market_cap, ath_market_cap)
 *
 * Uses getMultipleAccountsInfo for efficient RPC usage:
 * - 10,000 tokens = 100 RPC calls (vs 10,000 individual calls)
 */

import { createServer, IncomingMessage, ServerResponse } from 'http';
import { Connection, PublicKey } from '@solana/web3.js';
import { createClient, SupabaseClient } from '@supabase/supabase-js';
import { loadConfig, SupplySyncConfig } from './lib/config.js';
import { createRedisClient, REDIS_KEYS, REDIS_TTL } from './lib/redis.js';
import { getAblyBatchPublisher, flushAllBatches, getBatchStats, type BatchStats } from './lib/ably/batch-publisher.js';
import { ABLY_CHANNELS } from './lib/ably/config.js';

interface SyncStats {
  lastSyncTime: number | null;
  lastSyncDurationMs: number;
  totalTokensSynced: number;
  totalErrors: number;
  rpcCallCount: number;
  syncCount: number;
  athUpdates: number;
  ablyBatchStats?: BatchStats;
}

interface SyncResult {
  successCount: number;
  errorCount: number;
  totalTokens: number;
  rpcCallCount: number;
  durationMs: number;
  athUpdates: number;
}

interface TokenUpdate {
  address: string;
  supply: string;
  previousSupply: string | null;
  decimals: number;
  currentPrice: number | null;
  marketCap: number | null;
  athMarketCap: number | null;
  isAth: boolean;
  athAdjusted: boolean; // true if ATH was adjusted due to supply change
}

class SupplySyncService {
  private config: SupplySyncConfig;
  private connection: Connection;
  private supabase: SupabaseClient;
  private redis: ReturnType<typeof createRedisClient>;
  private stats: SyncStats;
  private syncInterval: NodeJS.Timeout | null = null;
  private healthServer: ReturnType<typeof createServer> | null = null;
  private isRunning = false;
  private isSyncing = false;
  private readonly healthPort = parseInt(process.env.HEALTH_PORT || '3004');

  constructor() {
    this.config = loadConfig();

    this.connection = new Connection(this.config.solana.rpcUrl, {
      commitment: 'confirmed',
    });

    this.supabase = createClient(
      this.config.supabase.url,
      this.config.supabase.serviceRoleKey,
      { auth: { autoRefreshToken: false, persistSession: false } }
    );

    this.redis = createRedisClient({
      url: this.config.redis.url,
      token: this.config.redis.token,
    });

    // Initialize the batch publisher (lazy loaded on first use)
    getAblyBatchPublisher();

    this.stats = {
      lastSyncTime: null,
      lastSyncDurationMs: 0,
      totalTokensSynced: 0,
      totalErrors: 0,
      rpcCallCount: 0,
      syncCount: 0,
      athUpdates: 0,
    };
  }

  /**
   * Start the service
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Service is already running');
    }

    console.log('[SupplySync] Starting...');

    // Start health server
    await this.startHealthServer();

    // Run initial sync immediately
    console.log('[SupplySync] Running initial sync...');
    await this.runSync();

    // Schedule periodic syncs
    this.syncInterval = setInterval(
      () => this.runSync(),
      this.config.syncIntervalMs
    );

    this.isRunning = true;
    console.log(`[SupplySync] Started. Sync interval: ${this.config.syncIntervalMs / 1000}s`);
  }

  /**
   * Start the health check server
   */
  private startHealthServer(): Promise<void> {
    return new Promise((resolve) => {
      this.healthServer = createServer((req: IncomingMessage, res: ServerResponse) => {
        if (req.url === '/health' || req.url === '/') {
          // Include current batch stats in health response
          this.stats.ablyBatchStats = getBatchStats();
          const status = {
            status: this.isRunning ? 'healthy' : 'starting',
            isSyncing: this.isSyncing,
            stats: this.stats,
            config: {
              syncIntervalMs: this.config.syncIntervalMs,
              batchSize: this.config.batchSize,
            },
          };
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(status, null, 2));
        } else {
          res.writeHead(404);
          res.end('Not Found');
        }
      });

      this.healthServer.listen(this.healthPort, () => {
        console.log(`[SupplySync] Health server listening on port ${this.healthPort}`);
        resolve();
      });
    });
  }

  /**
   * Run a single sync cycle
   */
  private async runSync(): Promise<void> {
    if (this.isSyncing) {
      console.log('[SupplySync] Sync already in progress, skipping...');
      return;
    }

    this.isSyncing = true;

    try {
      console.log('[SupplySync] Starting supply sync...');

      const result = await this.syncAllActiveTokenSupplies();

      this.stats.lastSyncTime = Date.now();
      this.stats.lastSyncDurationMs = result.durationMs;
      this.stats.totalTokensSynced += result.successCount;
      this.stats.totalErrors += result.errorCount;
      this.stats.rpcCallCount += result.rpcCallCount;
      this.stats.syncCount++;

      this.stats.athUpdates += result.athUpdates;

      console.log(
        `[SupplySync] Sync complete: ${result.successCount}/${result.totalTokens} tokens ` +
        `in ${result.durationMs}ms (${result.rpcCallCount} RPC calls, ${result.athUpdates} ATH updates)`
      );
    } catch (error) {
      console.error('[SupplySync] Sync failed:', error);
      this.stats.totalErrors++;
    } finally {
      this.isSyncing = false;
    }
  }

  /**
   * Sync supplies for all active tokens
   */
  private async syncAllActiveTokenSupplies(): Promise<SyncResult> {
    const startTime = Date.now();

    // 1. Get all active token addresses from Redis
    const activeTokens = await this.redis.smembers<string[]>(REDIS_KEYS.activeTokens());

    if (!activeTokens || activeTokens.length === 0) {
      console.log('[SupplySync] No active tokens to sync');
      return {
        successCount: 0,
        errorCount: 0,
        totalTokens: 0,
        rpcCallCount: 0,
        durationMs: Date.now() - startTime,
        athUpdates: 0,
      };
    }

    console.log(`[SupplySync] Found ${activeTokens.length} active tokens`);

    // 2. Split into batches (max 100 per RPC call)
    const batches = this.createBatches(activeTokens, this.config.batchSize);
    console.log(`[SupplySync] Processing ${batches.length} batches`);

    let successCount = 0;
    let errorCount = 0;
    let rpcCallCount = 0;
    let athUpdates = 0;

    // 3. Process each batch
    for (let i = 0; i < batches.length; i++) {
      const batch = batches[i];

      try {
        // SINGLE RPC CALL for entire batch
        const publicKeys = batch.map((addr) => new PublicKey(addr));
        const accountInfos = await this.connection.getMultipleAccountsInfo(publicKeys);
        rpcCallCount++;

        // 4. Parse supplies and decimals
        const tokenUpdates: TokenUpdate[] = [];

        for (let j = 0; j < accountInfos.length; j++) {
          const accountInfo = accountInfos[j];
          const address = batch[j];

          if (!accountInfo || !accountInfo.data || accountInfo.data.length < 45) {
            errorCount++;
            continue;
          }

          try {
            // Parse supply and decimals from SPL Token Mint account
            // Layout: 0-35 mint_authority, 36-43 supply (u64 LE), 44 decimals
            const supply = accountInfo.data.readBigUInt64LE(36);
            const decimals = accountInfo.data.readUInt8(44);
            tokenUpdates.push({
              address,
              supply: supply.toString(),
              previousSupply: null,
              decimals,
              currentPrice: null,
              marketCap: null,
              athMarketCap: null,
              isAth: false,
              athAdjusted: false,
            });
            successCount++;
          } catch {
            errorCount++;
          }
        }

        if (tokenUpdates.length === 0) continue;

        // 5. Get current prices, ATH values, and previous supplies from Redis
        // Batch fetch prices (current_price from token stats hash)
        const priceResults = await Promise.all(
          tokenUpdates.map((t) => this.redis.hget<string>(REDIS_KEYS.tokenStats(t.address), 'current_price'))
        );

        // Batch fetch ATH values
        const athResults = await Promise.all(
          tokenUpdates.map((t) => this.redis.get<string>(REDIS_KEYS.athMarketCap(t.address)))
        );

        // Batch fetch previous supplies (to detect burns)
        const prevSupplyResults = await Promise.all(
          tokenUpdates.map((t) => this.redis.get<string>(REDIS_KEYS.supply(t.address)))
        );

        // 6. Calculate market caps and adjust ATH for supply changes
        for (let k = 0; k < tokenUpdates.length; k++) {
          const update = tokenUpdates[k];
          const priceStr = priceResults[k];
          const athStr = athResults[k];
          const prevSupplyStr = prevSupplyResults[k];

          update.previousSupply = prevSupplyStr;

          if (priceStr) {
            const price = parseFloat(priceStr);
            const newSupplyNum = Number(update.supply) / Math.pow(10, update.decimals);
            const marketCap = price * newSupplyNum;

            update.currentPrice = price;
            update.marketCap = marketCap;

            // Get current ATH
            const currentAth = athStr ? parseFloat(athStr) : 0;

            // Check if supply changed and we have previous supply data
            if (prevSupplyStr && currentAth > 0) {
              const prevSupplyNum = Number(prevSupplyStr) / Math.pow(10, update.decimals);

              // If supply decreased (burn), adjust ATH proportionally
              if (newSupplyNum < prevSupplyNum) {
                const supplyRatio = newSupplyNum / prevSupplyNum;
                const adjustedAth = currentAth * supplyRatio;

                // After adjusting ATH for burn, check if current mcap exceeds it
                if (marketCap > adjustedAth) {
                  update.athMarketCap = marketCap;
                  update.isAth = true;
                } else {
                  update.athMarketCap = adjustedAth;
                  update.athAdjusted = true;
                }
                athUpdates++;
              } else {
                // Supply increased or unchanged - normal ATH check
                if (marketCap > currentAth) {
                  update.athMarketCap = marketCap;
                  update.isAth = true;
                  athUpdates++;
                } else {
                  update.athMarketCap = currentAth;
                }
              }
            } else {
              // No previous supply data - normal ATH check
              if (marketCap > currentAth) {
                update.athMarketCap = marketCap;
                update.isAth = true;
                athUpdates++;
              } else {
                update.athMarketCap = currentAth;
              }
            }
          }
        }

        // 7. Batch update Redis (supply + ATH if changed)
        const pipeline = this.redis.pipeline();

        for (const update of tokenUpdates) {
          pipeline.set(REDIS_KEYS.supply(update.address), update.supply, {
            ex: REDIS_TTL.SUPPLY,
          });

          // Update ATH if broken OR adjusted due to burn
          if ((update.isAth || update.athAdjusted) && update.athMarketCap !== null) {
            pipeline.set(REDIS_KEYS.athMarketCap(update.address), update.athMarketCap.toString());
          }
        }

        await pipeline.exec();

        // 8. Publish to Ably (tokens with price data only)
        const tokensWithPrice = tokenUpdates.filter((t) => t.currentPrice !== null);
        if (tokensWithPrice.length > 0) {
          await this.publishAblyUpdates(tokensWithPrice);
        }

        // 9. Batch update Supabase (in chunks to avoid timeouts)
        const dbChunkSize = 50;
        for (let k = 0; k < tokenUpdates.length; k += dbChunkSize) {
          const chunk = tokenUpdates.slice(k, k + dbChunkSize);

          // Use Promise.all for parallel updates within chunk
          await Promise.all(
            chunk.map((update) => {
              // eslint-disable-next-line @typescript-eslint/no-explicit-any
              const dbUpdate: Record<string, any> = { supply: update.supply };

              // Update market_cap if we have a price (recalculated with new supply)
              if (update.marketCap !== null) {
                dbUpdate.market_cap = update.marketCap;
              }

              // Update ATH if broken OR adjusted due to burn
              if ((update.isAth || update.athAdjusted) && update.athMarketCap !== null) {
                dbUpdate.ath_market_cap = update.athMarketCap;
              }

              return this.supabase
                .from('tokens')
                .update(dbUpdate)
                .eq('address', update.address);
            })
          );
        }
      } catch (error) {
        console.error(`[SupplySync] Batch ${i + 1} failed:`, error);
        errorCount += batch.length;
      }

      // Rate limiting: Wait 100ms between batches
      if (i < batches.length - 1) {
        await this.sleep(100);
      }
    }

    return {
      successCount,
      errorCount,
      totalTokens: activeTokens.length,
      rpcCallCount,
      durationMs: Date.now() - startTime,
      athUpdates,
    };
  }

  /**
   * Publish market cap and ATH updates to Ably
   * Uses batch publisher for rate limiting and efficiency
   */
  private async publishAblyUpdates(updates: TokenUpdate[]): Promise<void> {
    try {
      const batchPublisher = getAblyBatchPublisher();

      // Publish each token update via batch publisher
      for (const update of updates) {
        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const ablyUpdate: Record<string, any> = {
          market_cap: update.marketCap,
          ath_market_cap: update.athMarketCap,
        };

        // Only include is_ath flag when a new ATH is reached
        if (update.isAth) {
          ablyUpdate.is_ath = true;
        }

        await batchPublisher.publishTokenUpdate(ABLY_CHANNELS.TOKENS_UPDATES, {
          address: update.address,
          updates: ablyUpdate,
        });
      }
    } catch (error) {
      console.error('[SupplySync] Ably publish error:', error);
    }
  }

  /**
   * Split array into batches
   */
  private createBatches<T>(array: T[], batchSize: number): T[][] {
    const batches: T[][] = [];
    for (let i = 0; i < array.length; i += batchSize) {
      batches.push(array.slice(i, i + batchSize));
    }
    return batches;
  }

  /**
   * Sleep helper
   */
  private sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms));
  }

  /**
   * Stop the service
   */
  async stop(): Promise<void> {
    console.log('[SupplySync] Stopping...');

    if (this.syncInterval) {
      clearInterval(this.syncInterval);
      this.syncInterval = null;
    }

    // Flush any pending Ably messages before shutdown
    try {
      await flushAllBatches();
      console.log('[SupplySync] Flushed pending Ably messages');
    } catch (error) {
      console.error('[SupplySync] Error flushing Ably messages:', error);
    }

    if (this.healthServer) {
      this.healthServer.close();
      this.healthServer = null;
    }

    this.isRunning = false;
    console.log('[SupplySync] Stopped');
  }
}

/**
 * Main entry point
 */
async function main(): Promise<void> {
  const service = new SupplySyncService();

  const shutdown = async (signal: string) => {
    console.log(`\nReceived ${signal}, shutting down gracefully...`);
    await service.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  process.on('uncaughtException', (error) => {
    console.error('Uncaught exception:', error);
    shutdown('uncaughtException');
  });

  process.on('unhandledRejection', (reason) => {
    console.error('Unhandled rejection:', reason);
    shutdown('unhandledRejection');
  });

  try {
    await service.start();
  } catch (error) {
    console.error('Failed to start Supply Sync Service:', error);
    process.exit(1);
  }
}

main();
