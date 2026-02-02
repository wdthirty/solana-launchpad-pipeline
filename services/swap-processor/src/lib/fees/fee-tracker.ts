/**
 * Fee Tracker Service
 *
 * Tracks creator fees in real-time as swaps occur.
 * Uses batching to reduce database calls - flushes once per second.
 *
 * Fee Structure (Platform defaults - 50/50 split):
 * - Creator gets 50% of trading_fee from swap events
 * - Fees are only tracked when collected in SOL (not SPL tokens)
 *
 * CRITICAL: Fee filtering happens in SwapProcessor, not here.
 * This service always queues whatever is passed to it.
 */

import { createClient, SupabaseClient } from '@supabase/supabase-js';

/**
 * Creator share percentage (platform default)
 * Creator gets 50% of the trading fee, platform gets the other 50%
 */
const CREATOR_SHARE_BPS = 5000; // 50% = 5000 basis points

/** Batch flush interval in milliseconds */
const BATCH_FLUSH_INTERVAL_MS = 1000; // 1 second

interface PendingFee {
  tokenAddress: string;
  creatorWallet: string;
  feeLamports: bigint;
}

export interface FeeTrackerConfig {
  supabaseUrl: string;
  supabaseServiceKey: string;
  enableLogging?: boolean;
}

export interface FeeTrackerStats {
  dbcFeesQueued: number;
  dammFeesQueued: number;
  dbcFeesTotal: bigint;
  dammFeesTotal: bigint;
  flushCount: number;
  flushErrors: number;
}

export class FeeTrackerService {
  private supabase: SupabaseClient;
  private enableLogging: boolean;

  // Batched fee queues - aggregated by token address
  private pendingDBCFees: Map<string, PendingFee> = new Map();
  private pendingDAMMFees: Map<string, PendingFee> = new Map();

  // Flush timer
  private flushTimer: NodeJS.Timeout | null = null;
  private isFlushing = false;

  // Stats
  private stats: FeeTrackerStats = {
    dbcFeesQueued: 0,
    dammFeesQueued: 0,
    dbcFeesTotal: 0n,
    dammFeesTotal: 0n,
    flushCount: 0,
    flushErrors: 0,
  };

  constructor(config: FeeTrackerConfig) {
    this.supabase = createClient(config.supabaseUrl, config.supabaseServiceKey, {
      auth: {
        autoRefreshToken: false,
        persistSession: false,
      },
    });
    this.enableLogging = config.enableLogging ?? false;

    // Start the flush timer
    this.startFlushTimer();
  }

  /**
   * Start the periodic flush timer
   */
  private startFlushTimer(): void {
    if (this.flushTimer) return;

    this.flushTimer = setInterval(() => {
      this.flushAll().catch((err) => {
        this.logError('Error during periodic flush', err);
        this.stats.flushErrors++;
      });
    }, BATCH_FLUSH_INTERVAL_MS);

    // Don't keep process alive just for this timer
    this.flushTimer.unref();
  }

  /**
   * Stop the flush timer (for cleanup)
   */
  stopFlushTimer(): void {
    if (this.flushTimer) {
      clearInterval(this.flushTimer);
      this.flushTimer = null;
    }
  }

  /**
   * Flush all pending fees to database
   */
  async flushAll(): Promise<void> {
    if (this.isFlushing) return;
    this.isFlushing = true;

    try {
      await Promise.all([this.flushDBCFees(), this.flushDAMMFees()]);
      this.stats.flushCount++;
    } finally {
      this.isFlushing = false;
    }
  }

  /**
   * Flush pending DBC fees to database
   */
  private async flushDBCFees(): Promise<void> {
    if (this.pendingDBCFees.size === 0) return;

    // Swap out the pending map so new fees go to a fresh map
    const toFlush = this.pendingDBCFees;
    this.pendingDBCFees = new Map();

    // Process each token's aggregated fees
    const promises = Array.from(toFlush.values()).map(async (fee) => {
      try {
        const { error } = await this.supabase.rpc('increment_dbc_fees', {
          p_token_address: fee.tokenAddress,
          p_creator_wallet: fee.creatorWallet,
          p_fee_lamports: fee.feeLamports.toString(),
        });

        if (error) {
          this.logError(`Failed to flush DBC fee for ${fee.tokenAddress}`, error);
          this.stats.flushErrors++;
        } else {
          this.log(`Flushed DBC fee: ${fee.tokenAddress} = ${Number(fee.feeLamports) / 1e9} SOL`);
        }
      } catch (error) {
        this.logError(`Error flushing DBC fee for ${fee.tokenAddress}`, error);
        this.stats.flushErrors++;
      }
    });

    await Promise.all(promises);
  }

  /**
   * Flush pending DAMM fees to database
   */
  private async flushDAMMFees(): Promise<void> {
    if (this.pendingDAMMFees.size === 0) return;

    // Swap out the pending map so new fees go to a fresh map
    const toFlush = this.pendingDAMMFees;
    this.pendingDAMMFees = new Map();

    // Process each token's aggregated fees
    const promises = Array.from(toFlush.values()).map(async (fee) => {
      try {
        const { error } = await this.supabase.rpc('increment_damm_fees', {
          p_token_address: fee.tokenAddress,
          p_creator_wallet: fee.creatorWallet,
          p_fee_lamports: fee.feeLamports.toString(),
        });

        if (error) {
          this.logError(`Failed to flush DAMM fee for ${fee.tokenAddress}`, error);
          this.stats.flushErrors++;
        } else {
          this.log(`Flushed DAMM fee: ${fee.tokenAddress} = ${Number(fee.feeLamports) / 1e9} SOL`);
        }
      } catch (error) {
        this.logError(`Error flushing DAMM fee for ${fee.tokenAddress}`, error);
        this.stats.flushErrors++;
      }
    });

    await Promise.all(promises);
  }

  /**
   * Calculate creator's share of the trading fee
   */
  static calculateCreatorFee(tradingFeeLamports: bigint): bigint {
    return (tradingFeeLamports * BigInt(CREATOR_SHARE_BPS)) / 10000n;
  }

  /**
   * Queue DBC trading fee for batched update
   * Fees are aggregated per token and flushed every second
   *
   * IMPORTANT: Caller must verify isFeesInSol === true before calling
   */
  trackDBCFee(
    tokenAddress: string,
    creatorWallet: string,
    tradingFeeLamports: bigint
  ): void {
    const creatorFeeLamports = FeeTrackerService.calculateCreatorFee(tradingFeeLamports);

    if (creatorFeeLamports <= 0n) {
      return;
    }

    // Aggregate fees by token address
    const existing = this.pendingDBCFees.get(tokenAddress);
    if (existing) {
      existing.feeLamports += creatorFeeLamports;
    } else {
      this.pendingDBCFees.set(tokenAddress, {
        tokenAddress,
        creatorWallet,
        feeLamports: creatorFeeLamports,
      });
    }

    this.stats.dbcFeesQueued++;
    this.stats.dbcFeesTotal += creatorFeeLamports;
  }

  /**
   * Queue DAMM v2 trading fee for batched update
   * Fees are aggregated per token and flushed every second
   *
   * IMPORTANT: Caller must verify isFeesInSol === true before calling
   */
  trackDAMMFee(
    tokenAddress: string,
    creatorWallet: string,
    tradingFeeLamports: bigint
  ): void {
    const creatorFeeLamports = FeeTrackerService.calculateCreatorFee(tradingFeeLamports);

    if (creatorFeeLamports <= 0n) {
      return;
    }

    // Aggregate fees by token address
    const existing = this.pendingDAMMFees.get(tokenAddress);
    if (existing) {
      existing.feeLamports += creatorFeeLamports;
    } else {
      this.pendingDAMMFees.set(tokenAddress, {
        tokenAddress,
        creatorWallet,
        feeLamports: creatorFeeLamports,
      });
    }

    this.stats.dammFeesQueued++;
    this.stats.dammFeesTotal += creatorFeeLamports;
  }

  /**
   * Get tracker stats
   */
  getStats(): FeeTrackerStats {
    return {
      ...this.stats,
      // Return copies of bigints
      dbcFeesTotal: this.stats.dbcFeesTotal,
      dammFeesTotal: this.stats.dammFeesTotal,
    };
  }

  /**
   * Graceful shutdown - flush remaining fees
   */
  async shutdown(): Promise<void> {
    this.stopFlushTimer();

    // Final flush
    try {
      await this.flushAll();
      this.log('Fee tracker shut down, final flush complete');
    } catch (error) {
      this.logError('Error during shutdown flush', error);
    }
  }

  private log(message: string): void {
    if (this.enableLogging) {
      console.log(`[FeeTracker] ${message}`);
    }
  }

  private logError(message: string, error: unknown): void {
    console.error(`[FeeTracker] ${message}:`, error);
  }
}
