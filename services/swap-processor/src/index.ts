/**
 * Swap Processor Service
 *
 * EC2 service that:
 * 1. Consumes swap transactions from Kinesis (meteora-swaps stream)
 * 2. Parses DBC and DAMM v2 EvtSwap2 events from inner instructions
 * 3. Filters by platform tokens using pool-to-token Redis mapping
 * 4. Updates Redis with price, volume, trader stats (using pipelines)
 * 5. Publishes real-time updates to Ably
 * 6. Persists metrics to Supabase (batched/debounced)
 *
 * Architecture:
 * Kinesis (meteora-swaps) -> Consumer -> Parser -> Processor -> Redis + Ably + Supabase
 *
 * Optimizations (per reference implementation):
 * - Jupiter API for SOL price (60s TTL, fetch lock to prevent thundering herd)
 * - Token info caching (60s TTL, reduces Supabase load)
 * - Redis pipelines for batch operations
 * - Global EXPIRE optimization (every 50 swaps)
 * - Retry logic with exponential backoff
 */

import { createServer, IncomingMessage, ServerResponse } from 'http';
import { createClient } from '@supabase/supabase-js';
import { PublicKey } from '@solana/web3.js';
import { BorshCoder } from '@coral-xyz/anchor';
import { CpAmmIdl } from '@meteora-ag/cp-amm-sdk';
import {
  createRedisClient,
  RedisHelpers,
  loadConfig,
  METEORA_DBC_PROGRAM_ID,
  METEORA_DAMM_V2_PROGRAM_ID,
  EVENT_DISCRIMINATORS,
  REDIS_KEYS,
  REDIS_TTL,
  getAblyBatchPublisher,
  flushAllBatches,
  publishServiceStatusBatched,
  type AblyBatchPublisher,
  FeeTrackerService,
  recordSwapsProcessed,
  recordErrors,
  flushMetrics,
  LeaderElection,
  GracefulShutdown,
  setupSignalHandlers,
  SHUTDOWN_PRIORITIES,
} from './lib/index.js';
import { KinesisConsumer, KinesisRecord } from './kinesis-consumer.js';

// ==================== SOL Price Cache (Jupiter API) ====================

const JUPITER_BASE_URL = 'https://datapi.jup.ag';
const SOL_MINT = 'So11111111111111111111111111111111111111112';

/**
 * Fetch SOL price from Jupiter DatAPI
 * Same implementation as reference sol-price-fetcher.ts
 */
async function fetchSolPriceFromJupiter(): Promise<number> {
  try {
    const response = await fetch(
      `${JUPITER_BASE_URL}/v1/pools?assetIds=${SOL_MINT}`,
      {
        headers: { 'Accept': 'application/json' },
        signal: AbortSignal.timeout(5000),
      }
    );

    if (!response.ok) {
      throw new Error(`Jupiter DatAPI returned ${response.status}`);
    }

    const data = await response.json() as {
      pools: Array<{
        baseAsset: { id: string; usdPrice: number };
        quoteAsset: { id: string; usdPrice: number };
      }>;
    };

    for (const pool of data.pools || []) {
      if (pool.baseAsset?.id === SOL_MINT && pool.baseAsset?.usdPrice) {
        return pool.baseAsset.usdPrice;
      }
      if (pool.quoteAsset?.id === SOL_MINT && pool.quoteAsset?.usdPrice) {
        return pool.quoteAsset.usdPrice;
      }
    }

    throw new Error('SOL price not found in Jupiter response');
  } catch (error) {
    console.error('[SolPriceCache] Jupiter API error, using default $240:', error);
    return 240;
  }
}

/**
 * SOL Price Cache with fetch lock to prevent thundering herd
 */
class SolPriceCache {
  private price: number = 240;
  private lastFetch: number = 0;
  private readonly CACHE_DURATION_MS = 60000; // 60 seconds
  private fetchPromise: Promise<number> | null = null;

  async getPrice(): Promise<number> {
    const now = Date.now();

    // Return cached price if fresh
    if (now - this.lastFetch < this.CACHE_DURATION_MS) {
      return this.price;
    }

    // If a fetch is already in progress, wait for it
    if (this.fetchPromise !== null) {
      return this.fetchPromise;
    }

    // Start new fetch with lock
    this.fetchPromise = fetchSolPriceFromJupiter().finally(() => {
      this.fetchPromise = null;
    });

    this.price = await this.fetchPromise;
    this.lastFetch = Date.now();

    return this.price;
  }
}

const solPriceCache = new SolPriceCache();

// ==================== Retry Logic ====================

interface RetryOptions {
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
  context?: string;
}

/**
 * Retry a function with exponential backoff
 * Handles transient network failures
 */
async function withRetry<T>(
  fn: () => Promise<T>,
  options: RetryOptions = {}
): Promise<T> {
  const {
    maxAttempts = 3,
    baseDelayMs = 200,
    maxDelayMs = 5000,
    context = 'operation',
  } = options;

  let lastError: Error | null = null;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await fn();
    } catch (error: unknown) {
      lastError = error as Error;
      const errorMsg = (error as Error)?.message || String(error);

      // Check if retryable
      const isRetryable =
        errorMsg.includes('fetch failed') ||
        errorMsg.includes('ECONNRESET') ||
        errorMsg.includes('ETIMEDOUT') ||
        errorMsg.includes('ECONNREFUSED') ||
        errorMsg.includes('socket disconnected') ||
        errorMsg.includes('network') ||
        errorMsg.includes('TLS');

      if (!isRetryable || attempt === maxAttempts) {
        throw error;
      }

      // Exponential backoff with jitter
      const delay = Math.min(
        baseDelayMs * Math.pow(2, attempt - 1) + Math.random() * 100,
        maxDelayMs
      );

      console.log(`[Retry] ${context} failed (attempt ${attempt}/${maxAttempts}), retrying in ${Math.round(delay)}ms...`);
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }

  throw lastError;
}

/**
 * Kinesis payload format from stream-gateway
 */
interface StreamGatewayPayload {
  slot: number;
  signature: string;
  success: boolean;
  quoteToken?: 'SOL' | 'USDC' | 'USD1';
  /** Instruction type that triggered this: 'SWAP' (v1) or 'SWAP2' (v2) */
  instructionType?: 'SWAP' | 'SWAP2';
  accountKeys: string[];
  instructions: Array<{
    programIndex: number;
    accountIndexes: number[];
    data: string;
  }>;
  innerInstructions: Array<{
    index: number;
    instructions: Array<{
      programIndex: number;
      data: string;
    }>;
  }>;
}

/**
 * Bonding curve data from DBC EvtSwap2 event
 */
interface BondingCurveData {
  quoteReserveAmount: bigint;
  migrationThreshold: bigint;
  progress: number;
  isMigrated: boolean;
}

/**
 * Parsed swap result
 */
interface ParsedSwap {
  source: 'DBC' | 'DAMM_V2';
  tokenAddress: string;
  poolAddress: string;
  price: number;
  amount: number;
  type: 'buy' | 'sell';
  quoteToken: 'SOL' | 'USDC' | 'USD1';
  solAmount: number;
  traderWallet?: string;
  txSignature: string;
  timestamp: number;
  fees: {
    trading: number;
    protocol: number;
    referral: number;
    total: number;
  };
  rawFees: {
    tradingFeeLamports: bigint;
    isFeesInSol: boolean;
  };
  bondingCurveData?: BondingCurveData;
}

interface ServiceStats {
  recordsReceived: number;
  swapsParsed: number;
  swapsProcessed: number;
  swapsFiltered: number;
  parseErrors: number;
  processErrors: number;
  startTime: number;
}

// Create DAMM v2 coder for event decoding
// eslint-disable-next-line @typescript-eslint/no-explicit-any
const DAMM_V2_CODER = new BorshCoder(CpAmmIdl as any);

/**
 * ATH (all-time high) check result
 */
interface AthResult {
  isAth: boolean;
  athMarketCap: number;
  previousAthMarketCap: number | null;
}

/**
 * Pending DB update for a token
 */
interface PendingTokenUpdate {
  price: number;
  volume: number;
  lastTradeTime: number;
  marketCap: number;
  priceChange1h: number;
  priceChange24h: number;
  bondingCurveData?: BondingCurveData;
  athResult?: AthResult; // ATH tracking result
  timeout: NodeJS.Timeout; // Per-token debounce timer
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type SupabaseClient = ReturnType<typeof createClient<any>>;

// Token info cache entry (used in both local and Redis cache)
interface TokenInfoCache {
  address: string;
  supply: string; // Stored as string for Redis JSON serialization
  decimals: number;
  creatorWallet: string;
  name?: string;
  symbol?: string;
  logo?: string;
}

// Local cache entry with timestamp (for TTL checking)
interface LocalTokenInfoCache extends TokenInfoCache {
  cachedAt: number;
}

class SwapProcessorService {
  private consumer: KinesisConsumer;
  private supabase: SupabaseClient;
  private redis: ReturnType<typeof createRedisClient>;
  private redisHelpers: RedisHelpers;
  private ablyBatchPublisher: AblyBatchPublisher;
  private feeTracker: FeeTrackerService;
  private stats: ServiceStats;
  private isRunning = false;
  private statsInterval: NodeJS.Timeout | null = null;
  private healthServer: ReturnType<typeof createServer> | null = null;
  private readonly healthPort = parseInt(process.env.HEALTH_PORT || '3001');

  // Deduplication - stores { timestamp, instructionType } for SWAP2 prioritization
  private processedSignatures = new Map<string, { timestamp: number; instructionType: 'SWAP' | 'SWAP2' }>();
  private readonly DEDUP_WINDOW_MS = 30000;

  // Two-tier token info cache:
  // 1. Local in-memory cache (10s TTL) - fast, per-instance
  // 2. Redis cache (60s TTL) - shared across instances, reduces Supabase load
  private localTokenCache = new Map<string, LocalTokenInfoCache>();
  private readonly LOCAL_CACHE_TTL_MS = 10000;  // 10 seconds local cache
  private readonly REDIS_CACHE_TTL_SEC = 60;    // 60 seconds Redis cache
  private readonly LOCAL_CACHE_MAX_SIZE = 500;  // Smaller local cache

  // Per-token debounced DB writes - max 1 write per token per second (matches reference)
  private pendingDbUpdates = new Map<string, PendingTokenUpdate>();
  private readonly DB_DEBOUNCE_MS = 1000; // 1 second debounce per token

  // Global EXPIRE optimization - only set EXPIRE every N swaps per token
  private expireCounters = new Map<string, number>();
  private readonly EXPIRE_OPTIMIZATION_INTERVAL = 50; // Set EXPIRE every 50 swaps

  // Batched featured score updates - reduces Redis reads by ~80%
  // Instead of 2 reads per swap, we batch and flush every 100ms
  private pendingFeaturedScoreUpdates = new Map<string, number>(); // tokenAddress -> lastTradeTime
  private featuredScoreFlushTimeout: NodeJS.Timeout | null = null;
  private readonly FEATURED_SCORE_BATCH_INTERVAL_MS = 100; // 100ms batching window

  constructor() {
    const config = loadConfig();

    this.consumer = new KinesisConsumer({
      streamName: process.env.KINESIS_SWAPS_STREAM || 'meteora-swaps-dev',
      region: process.env.AWS_REGION || 'us-east-1',
      batchSize: 100,
      pollIntervalMs: 200,
      onRecords: this.handleRecords.bind(this),
      onError: this.handleConsumerError.bind(this),
    });

    this.supabase = createClient(
      config.supabase.url,
      config.supabase.serviceRoleKey,
      { auth: { autoRefreshToken: false, persistSession: false } }
    );

    this.redis = createRedisClient({
      url: config.redis.url,
      token: config.redis.token,
    });
    this.redisHelpers = new RedisHelpers(this.redis);

    // Initialize fee tracker (batched fee updates to Supabase)
    this.feeTracker = new FeeTrackerService({
      supabaseUrl: config.supabase.url,
      supabaseServiceKey: config.supabase.serviceRoleKey,
      enableLogging: true,
    });

    // Initialize Ably batch publisher (handles rate limiting & batching)
    this.ablyBatchPublisher = getAblyBatchPublisher();
    if (this.ablyBatchPublisher.isPublishingEnabled()) {
      console.log('[SwapProcessorService] Ably batch publisher enabled');
    } else {
      console.log('[SwapProcessorService] Ably batch publisher disabled (no API key)');
    }

    this.stats = {
      recordsReceived: 0,
      swapsParsed: 0,
      swapsProcessed: 0,
      swapsFiltered: 0,
      parseErrors: 0,
      processErrors: 0,
      startTime: Date.now(),
    };
  }

  /**
   * Warm up Redis cache with pool mappings from Supabase
   * Loads all active tokens and their pool addresses into Redis
   * This ensures swap filtering works immediately after startup
   */
  private async warmUpPoolMappings(): Promise<void> {
    console.log('[SwapProcessorService] Warming up pool mappings from Supabase...');

    try {
      let totalTokens = 0;
      let dbcPools = 0;
      let dammV2Pools = 0;
      let page = 0;
      const pageSize = 1000;

      // Paginate through all active tokens
      while (true) {
        const { data: tokens, error } = await this.supabase
          .from('tokens')
          .select('address, pool_address, damm_v2_pool_address')
          .eq('is_active', true)
          .range(page * pageSize, (page + 1) * pageSize - 1);

        if (error) {
          console.error('[SwapProcessorService] Error fetching tokens for warmup:', error.message);
          break;
        }

        if (!tokens || tokens.length === 0) break;

        // Use pipeline for batch Redis operations
        const pipeline = this.redis.pipeline();

        for (const token of tokens) {
          // Add to platform tokens set
          pipeline.sadd(REDIS_KEYS.platformTokens(), token.address);

          // Add DBC pool mapping
          if (token.pool_address) {
            pipeline.set(`pool:${token.pool_address}:token`, token.address);
            dbcPools++;
          }

          // Add DAMM v2 pool mapping
          if (token.damm_v2_pool_address) {
            pipeline.set(`pool:${token.damm_v2_pool_address}:token`, token.address);
            dammV2Pools++;
          }
        }

        await pipeline.exec();

        totalTokens += tokens.length;
        page++;

        // If we got fewer than pageSize, we're done
        if (tokens.length < pageSize) break;
      }

      console.log(
        `[SwapProcessorService] Warmup complete: ${totalTokens} tokens, ` +
        `${dbcPools} DBC pools, ${dammV2Pools} DAMM v2 pools`
      );
    } catch (error) {
      console.error('[SwapProcessorService] Warmup failed:', error);
      // Don't throw - service can still work, just might miss some swaps initially
    }
  }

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
        console.log('[SwapProcessorService] Health server listening on port ' + this.healthPort);
        resolve();
      });
    });
  }

  async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Service is already running');
    }

    console.log('[SwapProcessorService] Starting...');

    await this.startHealthServer();

    // Warm up Redis cache with pool mappings from Supabase
    // This ensures we have all platform tokens ready before processing swaps
    await this.warmUpPoolMappings();

    await this.consumer.start();

    this.isRunning = true;
    this.statsInterval = setInterval(() => this.logStats(), 60000);

    // Note: DB writes use per-token debouncing (no global interval needed)

    // Publish service online status
    await publishServiceStatusBatched('swap-processor', 'online');

    console.log('[SwapProcessorService] Started successfully');
  }

  private async handleRecords(records: KinesisRecord[]): Promise<void> {
    this.stats.recordsReceived += records.length;

    for (const record of records) {
      await this.processRecord(record);
    }
  }

  private async processRecord(record: KinesisRecord): Promise<void> {
    try {
      const payload = record.data.toString('utf-8');
      const txData = JSON.parse(payload) as StreamGatewayPayload;

      // Skip failed transactions
      if (!txData.success) return;

      // Deduplication check with SWAP2 prioritization
      // If same transaction arrives via both SWAP and SWAP2 streams:
      // - SWAP2 always wins (more accurate data)
      // - If SWAP2 already processed, skip SWAP
      // - If SWAP was processed but now SWAP2 arrives, skip (already got data)
      const signature = txData.signature;
      const incomingType = txData.instructionType || 'SWAP';
      const existing = this.processedSignatures.get(signature);

      if (existing) {
        // Already processed - only reprocess if upgrading from SWAP to SWAP2
        // In practice, we just skip since both emit same EvtSwap2 event
        return;
      }
      this.processedSignatures.set(signature, { timestamp: Date.now(), instructionType: incomingType });

      // Cleanup old signatures periodically
      if (this.stats.recordsReceived % 100 === 0) {
        this.cleanupProcessedSignatures();
      }

      // Parse the swap event from inner instructions
      const swap = await this.parseSwap(txData);
      if (!swap) {
        return; // Not a valid swap or not our platform token
      }

      this.stats.swapsParsed++;

      // Process the swap
      await this.processSwap(swap);
      this.stats.swapsProcessed++;

      // Record CloudWatch metric
      recordSwapsProcessed(1, swap.source);

    } catch (error) {
      this.stats.processErrors++;
      recordErrors(1);
      console.error('[SwapProcessorService] Error processing record:', error);
    }
  }

  /**
   * Parse swap from stream-gateway payload
   */
  private async parseSwap(tx: StreamGatewayPayload): Promise<ParsedSwap | null> {
    try {
      const { accountKeys, innerInstructions, signature } = tx;

      // Try to find EvtSwap2 event in inner instructions
      for (const innerIx of innerInstructions) {
        for (const ix of innerIx.instructions) {
          const programId = accountKeys[ix.programIndex];
          if (!programId) continue;

          // Decode base64 instruction data
          const dataBuffer = Buffer.from(ix.data, 'base64');
          if (dataBuffer.length < 16) continue;

          // Check if DBC program
          if (programId === METEORA_DBC_PROGRAM_ID.toBase58()) {
            const event = this.decodeDBCEvtSwap2(dataBuffer);
            if (event) {
              // Check if this is a platform token using pool-to-token mapping
              const tokenAddress = await this.redisHelpers.getTokenByPool(event.poolAddress);
              if (!tokenAddress) {
                // Debug: Log first few filtered pools
                if (this.stats.swapsFiltered < 10) {
                  console.log(`[DEBUG] DBC Pool not found: ${event.poolAddress}`);
                }
                this.stats.swapsFiltered++;
                return null; // Not our token
              }

              // For DBC, get trader from first account key (signer)
              const traderWallet = accountKeys[0];
              return this.buildParsedSwap({ ...event, traderWallet }, 'DBC', tokenAddress, signature);
            }
          }

          // Check if DAMM v2 program
          if (programId === METEORA_DAMM_V2_PROGRAM_ID.toBase58()) {
            const event = this.decodeDAMMv2EvtSwap2(dataBuffer);
            if (event) {
              const tokenAddress = await this.redisHelpers.getTokenByPool(event.poolAddress);
              if (!tokenAddress) {
                // Debug: Log first few filtered pools
                if (this.stats.swapsFiltered < 10) {
                  console.log(`[DEBUG] DAMM v2 Pool not found: ${event.poolAddress}`);
                }
                this.stats.swapsFiltered++;
                return null;
              }

              // Get quote token for this pool (SOL by default, USDC for special pools)
              const quoteToken = await this.redisHelpers.getPoolQuoteToken(event.poolAddress);

              return this.buildParsedSwap(event, 'DAMM_V2', tokenAddress, signature, quoteToken);
            }
          }
        }
      }

      return null;
    } catch (error) {
      this.stats.parseErrors++;
      return null;
    }
  }

  /**
   * Decode DBC EvtSwap2 event
   * Structure per reference/lib/meteora/event-decoder.ts:
   * - discriminator (8 bytes)
   * - pool (32 bytes)
   * - config (32 bytes)
   * - trade_direction (u8)
   * - has_referral (u8)
   * - SwapParameters2 (17 bytes: amount0 u64, amount1 u64, swapMode u8)
   * - SwapResult2 (72 bytes: 8 u64s + 1 u128)
   * - quoteReserveAmount (u64)
   * - migrationThreshold (u64)
   * - currentTimestamp (u64)
   */
  private decodeDBCEvtSwap2(data: Buffer): {
    poolAddress: string;
    tradeDirection: number;
    inputAmount: bigint;
    outputAmount: bigint;
    tradingFee: bigint;
    protocolFee: bigint;
    referralFee: bigint;
    excludedFeeInputAmount: bigint;
    includedFeeInputAmount: bigint;
    quoteReserveAmount: bigint;
    migrationThreshold: bigint;
  } | null {
    try {
      // Try with 8-byte skip (CPI wrapper)
      let eventData = data;

      // Check discriminator at offset 0
      let discriminator = Array.from(data.subarray(0, 8));
      if (JSON.stringify(discriminator) !== JSON.stringify(Array.from(EVENT_DISCRIMINATORS.DBC_EVT_SWAP2))) {
        // Try skipping 8 bytes
        if (data.length <= 8) return null;
        eventData = data.subarray(8);
        discriminator = Array.from(eventData.subarray(0, 8));
        if (JSON.stringify(discriminator) !== JSON.stringify(Array.from(EVENT_DISCRIMINATORS.DBC_EVT_SWAP2))) {
          return null;
        }
      }

      // Minimum size: 8 (disc) + 32 (pool) + 32 (config) + 1 (dir) + 1 (ref) + 17 (params) + 72 (result) + 8 + 8 + 8 = 187 bytes
      if (eventData.length < 187) {
        return null;
      }

      let offset = 8;

      // Read pool (32 bytes)
      const poolAddress = new PublicKey(eventData.subarray(offset, offset + 32)).toBase58();
      offset += 32;

      // Skip config (32 bytes)
      offset += 32;

      // Read trade_direction (u8)
      const tradeDirection = eventData.readUInt8(offset);
      offset += 1;

      // Skip has_referral (u8)
      offset += 1;

      // Skip SwapParameters2 (17 bytes: amount0 u64, amount1 u64, swapMode u8)
      offset += 17;

      // Read SwapResult2 (72 bytes total)
      // includedFeeInputAmount (u64)
      const includedFeeInputAmount = eventData.readBigUInt64LE(offset);
      offset += 8;
      // excludedFeeInputAmount (u64)
      const excludedFeeInputAmount = eventData.readBigUInt64LE(offset);
      offset += 8;
      // amountLeft (u64) - skip
      offset += 8;
      // outputAmount (u64)
      const outputAmount = eventData.readBigUInt64LE(offset);
      offset += 8;
      // nextSqrtPrice (u128) - skip
      offset += 16;
      // tradingFee (u64)
      const tradingFee = eventData.readBigUInt64LE(offset);
      offset += 8;
      // protocolFee (u64)
      const protocolFee = eventData.readBigUInt64LE(offset);
      offset += 8;
      // referralFee (u64)
      const referralFee = eventData.readBigUInt64LE(offset);
      offset += 8;

      // BONDING CURVE DATA - comes directly after SwapResult2
      // quoteReserveAmount (u64)
      const quoteReserveAmount = eventData.readBigUInt64LE(offset);
      offset += 8;
      // migrationThreshold (u64)
      const migrationThreshold = eventData.readBigUInt64LE(offset);
      offset += 8;
      // currentTimestamp (u64) - skip for now

      return {
        poolAddress,
        tradeDirection,
        inputAmount: excludedFeeInputAmount,
        outputAmount,
        tradingFee,
        protocolFee,
        referralFee,
        excludedFeeInputAmount,
        includedFeeInputAmount,
        quoteReserveAmount,
        migrationThreshold,
      };
    } catch {
      return null;
    }
  }

  /**
   * Decode DAMM v2 EvtSwap2 event using Anchor coder
   */
  private decodeDAMMv2EvtSwap2(data: Buffer): {
    poolAddress: string;
    traderWallet?: string;
    tradeDirection: number;
    collectFeeMode: number;
    inputAmount: bigint;
    outputAmount: bigint;
    tradingFee: bigint;
    protocolFee: bigint;
    partnerFee: bigint;
    referralFee: bigint;
    excludedFeeInputAmount: bigint;
  } | null {
    try {
      // DAMM v2 CPI wrapper discriminator
      const DAMM_CPI_WRAPPER_DISC = [228, 69, 165, 46, 81, 203, 154, 29];
      const outerDisc = Array.from(data.subarray(0, 8));

      if (JSON.stringify(outerDisc) !== JSON.stringify(DAMM_CPI_WRAPPER_DISC)) {
        return null;
      }

      if (data.length < 16) return null;

      // Check EvtSwap2 discriminator at offset 8
      const EVTSWAP2_DISC = [189, 66, 51, 168, 38, 80, 117, 153];
      const innerDisc = Array.from(data.subarray(8, 16));
      if (JSON.stringify(innerDisc) !== JSON.stringify(EVTSWAP2_DISC)) {
        return null;
      }

      // Use Anchor coder to decode
      const eventData = data.subarray(8);
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const decoded = (DAMM_V2_CODER.events as any).decode(eventData);
      if (!decoded) return null;

      const raw = decoded.data as {
        pool?: unknown;
        params?: { amount_0?: string; amount_1?: string };
        swap_result?: {
          included_fee_input_amount?: string;
          excluded_fee_input_amount?: string;
          output_amount?: string;
          trading_fee?: string;
          protocol_fee?: string;
          partner_fee?: string;
          referral_fee?: string;
        };
        trade_direction?: number;
        collect_fee_mode?: number;
      };

      const poolAddress = raw.pool ? String(raw.pool) : '';

      // Extract trader wallet manually from raw event data
      // Layout after 8-byte inner discriminator: pool (32) + user (32) + ...
      // The Anchor coder doesn't decode the user field, so we extract it manually
      let traderWallet: string | undefined;
      if (eventData.length >= 8 + 32 + 32) {
        const userBytes = eventData.subarray(8 + 32, 8 + 32 + 32);
        traderWallet = new PublicKey(userBytes).toBase58();
      }
      const tradeDirection = raw.trade_direction || 0;
      const collectFeeMode = raw.collect_fee_mode || 0;

      const inputAmount = BigInt(raw.swap_result?.included_fee_input_amount || '0');
      const excludedFeeInputAmount = BigInt(raw.swap_result?.excluded_fee_input_amount || '0');
      const outputAmount = BigInt(raw.swap_result?.output_amount || '0');
      const tradingFee = BigInt(raw.swap_result?.trading_fee || '0');
      const protocolFee = BigInt(raw.swap_result?.protocol_fee || '0');
      const partnerFee = BigInt(raw.swap_result?.partner_fee || '0');
      const referralFee = BigInt(raw.swap_result?.referral_fee || '0');

      return {
        poolAddress,
        traderWallet,
        tradeDirection,
        collectFeeMode,
        inputAmount,
        outputAmount,
        tradingFee,
        protocolFee,
        partnerFee,
        referralFee,
        excludedFeeInputAmount,
      };
    } catch {
      return null;
    }
  }

  /**
   * Build parsed swap from event data
   */
  private buildParsedSwap(
    event: {
      poolAddress: string;
      traderWallet?: string;
      tradeDirection: number;
      inputAmount: bigint;
      outputAmount: bigint;
      tradingFee: bigint;
      protocolFee: bigint;
      referralFee: bigint;
      excludedFeeInputAmount: bigint;
      includedFeeInputAmount?: bigint; // DBC has this for anti-sniper detection
      collectFeeMode?: number;
      partnerFee?: bigint;
      // DBC always has these, DAMM v2 doesn't
      quoteReserveAmount?: bigint;
      migrationThreshold?: bigint;
    },
    source: 'DBC' | 'DAMM_V2',
    tokenAddress: string,
    txSignature: string,
    quoteToken: 'SOL' | 'USDC' | 'USD1' = 'SOL'
  ): ParsedSwap {
    // All platform tokens are 6 decimals
    // Quote token decimals: SOL = 9, USDC = 6, USD1 = 6
    const tokenDecimals = 6;
    const quoteDecimals = quoteToken === 'SOL' ? 9 : 6;

    // Trade direction: 1 = BUY (quote -> base), 0 = SELL (base -> quote)
    const isBuy = event.tradeDirection === 1;

    // Calculate total fees (in raw units, before decimal conversion)
    const totalFeesRaw = event.tradingFee + event.protocolFee + event.referralFee + (event.partnerFee || BigInt(0));

    // Determine if we should add fees back to output for price calculation
    // The formula price = excludedFeeInputAmount / (outputAmount + totalFees) only works
    // when fees are in the SAME denomination as output.
    //
    // For DAMM v2:
    //   - collectFeeMode == 0: fees in quote token
    //   - collectFeeMode == 1: fees in output token
    //   - feeOnInput = (collectFeeMode == 1 && tradeDirection == 1)
    //
    // For DBC:
    //   - fees are ALWAYS in quote (SOL)
    //   - hasAntiSniperFees = excludedFeeInputAmount !== includedFeeInputAmount
    //   - If anti-sniper active, fees already deducted from input, don't add to output
    //
    // We can only add fees to output when fees denomination matches output denomination:
    //   - SELL (output = quote): always add fees (fees are in quote for both DBC and DAMM v2 mode 0)
    //   - BUY (output = base): only add fees if collectFeeMode == 1 (fees in output token)

    let shouldAddFeesToOutput: boolean;
    if (source === 'DAMM_V2') {
      const collectFeeMode = event.collectFeeMode || 0;
      const feeOnInput = collectFeeMode === 1 && event.tradeDirection === 1;
      if (feeOnInput) {
        // Fees deducted from input, don't add to output
        shouldAddFeesToOutput = false;
      } else if (collectFeeMode === 1) {
        // collectFeeMode == 1 means fees in output token, safe to add
        shouldAddFeesToOutput = true;
      } else {
        // collectFeeMode == 0 means fees in quote
        // Only add to output if output is quote (i.e., SELL)
        shouldAddFeesToOutput = !isBuy;
      }
    } else {
      // DBC: fees always in quote (SOL)
      const hasAntiSniperFees = event.includedFeeInputAmount !== undefined &&
        event.excludedFeeInputAmount !== event.includedFeeInputAmount;
      if (hasAntiSniperFees) {
        // Anti-sniper active, fees deducted from input
        shouldAddFeesToOutput = false;
      } else {
        // No anti-sniper, fees deducted from output
        // Only add to output if output is quote (i.e., SELL)
        shouldAddFeesToOutput = !isBuy;
      }
    }

    // Calculate price
    const inputAmountRaw = Number(event.excludedFeeInputAmount);
    const outputAmountRaw = shouldAddFeesToOutput
      ? Number(event.outputAmount + totalFeesRaw)
      : Number(event.outputAmount);

    // Apply decimals and calculate ratio
    const inputDecimalized = inputAmountRaw / Math.pow(10, isBuy ? quoteDecimals : tokenDecimals);
    const outputDecimalized = outputAmountRaw / Math.pow(10, isBuy ? tokenDecimals : quoteDecimals);
    const meteoraRatio = inputDecimalized / outputDecimalized;

    // For BUY: input=quote, output=base, ratio = quote/base = price ✓
    // For SELL: input=base, output=quote, ratio = base/quote = 1/price, need to invert
    const price = isBuy ? meteoraRatio : (1 / meteoraRatio);

    // Calculate token and quote amounts for volume tracking
    let tokenAmount: number;
    let quoteAmount: number;
    if (isBuy) {
      tokenAmount = outputAmountRaw / Math.pow(10, tokenDecimals);
      quoteAmount = inputAmountRaw / Math.pow(10, quoteDecimals);
    } else {
      tokenAmount = inputAmountRaw / Math.pow(10, tokenDecimals);
      quoteAmount = outputAmountRaw / Math.pow(10, quoteDecimals);
    }

    // Calculate fees (decimalized, for tracking)
    const tradingFee = Number(event.tradingFee) / Math.pow(10, quoteDecimals);
    const protocolFee = Number(event.protocolFee) / Math.pow(10, quoteDecimals);
    const referralFee = Number(event.referralFee) / Math.pow(10, quoteDecimals);
    const partnerFee = event.partnerFee ? Number(event.partnerFee) / Math.pow(10, quoteDecimals) : 0;

    // Determine if fees are in SOL (vs other quote tokens like USDC/USD1)
    // DBC: fees always in quote token, which is SOL for our pools
    // DAMM v2: depends on collectFeeMode and actual quote token
    let isFeesInSol = false;
    if (source === 'DBC') {
      // DBC fees are always in quote token
      isFeesInSol = (quoteToken === 'SOL');
    } else if (source === 'DAMM_V2') {
      const collectFeeMode = event.collectFeeMode || 0;
      // collectFeeMode=1: fees collected only in token B (quote token)
      // collectFeeMode=0: fees collected in both tokens
      // Only set to true if fees are in quote AND quote is SOL
      if (collectFeeMode === 1) {
        isFeesInSol = (quoteToken === 'SOL');
      }
    }

    // Calculate bonding curve progress for DBC swaps
    let bondingCurveData: BondingCurveData | undefined;
    if (source === 'DBC' && event.quoteReserveAmount !== undefined && event.migrationThreshold !== undefined) {
      const quoteReserveAmount = event.quoteReserveAmount;
      const migrationThreshold = event.migrationThreshold;

      // Calculate progress percentage
      const progress = migrationThreshold > BigInt(0)
        ? Math.min((Number(quoteReserveAmount) / Number(migrationThreshold)) * 100, 100)
        : 0;

      // Token is migrated when reserve >= threshold
      const isMigrated = quoteReserveAmount >= migrationThreshold;

      bondingCurveData = {
        quoteReserveAmount,
        migrationThreshold,
        progress,
        isMigrated,
      };
    }

    return {
      source,
      tokenAddress,
      poolAddress: event.poolAddress,
      price,
      amount: tokenAmount,
      type: isBuy ? 'buy' : 'sell',
      quoteToken,
      solAmount: quoteAmount,
      traderWallet: event.traderWallet,
      txSignature,
      timestamp: Date.now(),
      fees: {
        trading: tradingFee,
        protocol: protocolFee,
        referral: referralFee + partnerFee,
        total: tradingFee + protocolFee + referralFee + partnerFee,
      },
      rawFees: {
        tradingFeeLamports: event.tradingFee,
        isFeesInSol,
      },
      bondingCurveData,
    };
  }

  /**
   * Process a parsed swap - update Redis, Ably, queue DB update
   * Uses Redis pipelines for better performance
   */
  private async processSwap(swap: ParsedSwap): Promise<void> {
    const { tokenAddress, price, amount, timestamp, type, traderWallet, quoteToken } = swap;

    // Get SOL price for USD conversion
    const solPriceUsd = await this.getSolPrice();

    // Convert price to USD
    // - SOL pools: price is in SOL, multiply by SOL price
    // - USDC/USD1 pools: price is already in USD (both are $1 stablecoins)
    const priceUsd = quoteToken === 'SOL' ? price * solPriceUsd : price;

    // Calculate USD volume
    const volumeInQuote = amount * price;
    const volumeUsd = quoteToken === 'SOL' ? volumeInQuote * solPriceUsd : volumeInQuote;

    // Get token info for accurate market cap (uses cached supply)
    const tokenInfo = await this.getTokenInfo(tokenAddress);
    const supply = tokenInfo ? Number(tokenInfo.supply) / Math.pow(10, tokenInfo.decimals) : 1_000_000_000;
    const marketCap = priceUsd * supply;

    // ATH tracking - check if current market cap exceeds ATH (GET only, SET in pipeline)
    const athCheck = await this.checkAth(tokenAddress, marketCap);
    const athResult: AthResult = {
      isAth: athCheck.isAth,
      athMarketCap: athCheck.athMarketCap,
      previousAthMarketCap: athCheck.previousAthMarketCap,
    };

    // Determine if we should set EXPIRE on this swap (every 50 swaps per token)
    const shouldExpire = this.shouldSetExpire(tokenAddress);

    // Use Redis pipeline for batch operations
    const pipeline = this.redis.pipeline();

    // ATH update in pipeline (if needed)
    if (athCheck.shouldUpdate) {
      pipeline.set(REDIS_KEYS.athMarketCap(tokenAddress), athCheck.athMarketCap.toString());
    }

    // Update token stats hash
    pipeline.hset(REDIS_KEYS.tokenStats(tokenAddress), {
      current_price: priceUsd.toString(),
      last_trade_time: timestamp.toString(),
      last_trade_price: priceUsd.toString(),
    });

    // Increment volumes
    pipeline.hincrbyfloat(REDIS_KEYS.volume24h(tokenAddress), 'total', volumeUsd);
    pipeline.incrbyfloat(REDIS_KEYS.volume1h(tokenAddress), volumeUsd);

    // Add to price history
    pipeline.zadd(REDIS_KEYS.priceHistory(tokenAddress), {
      score: timestamp,
      member: priceUsd.toString(),
    });

    // Mark token as active
    pipeline.sadd(REDIS_KEYS.activeTokens(), tokenAddress);

    // Add unique trader (HyperLogLog)
    if (traderWallet) {
      pipeline.pfadd(REDIS_KEYS.uniqueTraders(tokenAddress, '1h'), traderWallet);
      pipeline.pfadd(REDIS_KEYS.uniqueTraders(tokenAddress, '24h'), traderWallet);
    }

    // CRITICAL: Always set EXPIRE on token stats to prevent memory leak
    // (tokens with <50 swaps would never get TTL otherwise)
    pipeline.expire(REDIS_KEYS.tokenStats(tokenAddress), REDIS_TTL.TOKEN_STATS);

    // Set EXPIRE on other keys only every N swaps (optimization to reduce Redis bandwidth)
    if (shouldExpire) {
      pipeline.expire(REDIS_KEYS.volume24h(tokenAddress), REDIS_TTL.VOLUME_24H);
      pipeline.expire(REDIS_KEYS.volume1h(tokenAddress), REDIS_TTL.VOLUME_1H);
      pipeline.expire(REDIS_KEYS.priceHistory(tokenAddress), REDIS_TTL.PRICE_HISTORY);
      pipeline.expire(REDIS_KEYS.activeTokens(), REDIS_TTL.ACTIVE_TOKENS);
      if (traderWallet) {
        pipeline.expire(REDIS_KEYS.uniqueTraders(tokenAddress, '1h'), REDIS_TTL.UNIQUE_TRADERS_1H);
        pipeline.expire(REDIS_KEYS.uniqueTraders(tokenAddress, '24h'), REDIS_TTL.UNIQUE_TRADERS_24H);
      }
    }

    // Execute pipeline
    await pipeline.exec();

    // Calculate price changes (1h and 24h) and get cumulative 24h volume - these need separate reads
    const [price1hAgo, price24hAgo, volume24h] = await Promise.all([
      this.redisHelpers.getPriceHoursAgo(tokenAddress, 1),
      this.redisHelpers.getPriceHoursAgo(tokenAddress, 24),
      this.redisHelpers.getVolume24h(tokenAddress),
    ]);

    const priceChange1h = price1hAgo ? ((priceUsd - price1hAgo) / price1hAgo) * 100 : 0;
    const priceChange24h = price24hAgo ? ((priceUsd - price24hAgo) / price24hAgo) * 100 : 0;

    // Queue DB update (batched, flushed every 100ms)
    this.queueDbUpdate(tokenAddress, priceUsd, volumeUsd, timestamp, marketCap, priceChange1h, priceChange24h, swap.bondingCurveData, athResult);

    // Publish to Ably (batched with rate limiting) - use cumulative 24h volume, not swap volume
    await this.publishAblyUpdate(tokenAddress, priceUsd, volume24h, marketCap, priceChange1h, priceChange24h, swap.bondingCurveData, athResult);

    // Update featured score (inlined per CLAUDE.md)
    await this.updateFeaturedScore(tokenAddress, timestamp);

    // Track creator fees (if fees are in SOL and we have creator wallet)
    await this.trackCreatorFees(swap, tokenAddress);

    const swapType = type.toUpperCase();
    const traderInfo = traderWallet ? ` | Trader: ${traderWallet.substring(0, 8)}...` : ' | No trader';
    console.log('[SwapProcessorService] ' + swapType + ' ' + swap.source + ' | ' + tokenAddress.substring(0, 8) + '... @ $' + priceUsd.toFixed(8) + ' | Vol: $' + volumeUsd.toFixed(2) + traderInfo);
  }

  /**
   * Track creator fees from swap
   *
   * CRITICAL: Only track fees when:
   * 1. rawFees exists
   * 2. creator_wallet exists (from token info)
   * 3. isFeesInSol === true (fees collected in SOL, not SPL tokens)
   * 4. tradingFeeLamports > 0
   */
  private async trackCreatorFees(swap: ParsedSwap, tokenAddress: string): Promise<void> {
    // Must have rawFees (all platform pools use SOL as quote)
    if (!swap.rawFees) {
      return;
    }

    const { tradingFeeLamports, isFeesInSol } = swap.rawFees;

    // CRITICAL: Only track fees when isFeesInSol is EXPLICITLY true
    if (isFeesInSol !== true || tradingFeeLamports <= 0n) {
      return;
    }

    // Get creator wallet from token info (cached)
    const tokenInfo = await this.getTokenInfo(tokenAddress);
    if (!tokenInfo?.creatorWallet) {
      return;
    }

    // Log significant fees (> 0.01 SOL)
    const feeInSol = Number(tradingFeeLamports) / 1e9;
    if (feeInSol > 0.01) {
      console.log(`[FeeTracker] ${swap.source} ${swap.type} | ${feeInSol.toFixed(4)} SOL | ${tokenAddress.substring(0, 8)}...`);
    }

    // Track based on source
    try {
      if (swap.source === 'DBC') {
        this.feeTracker.trackDBCFee(tokenAddress, tokenInfo.creatorWallet, tradingFeeLamports);
      } else if (swap.source === 'DAMM_V2') {
        this.feeTracker.trackDAMMFee(tokenAddress, tokenInfo.creatorWallet, tradingFeeLamports);
      }
    } catch (error) {
      // Fee tracking errors shouldn't block swap processing
      console.error('[FeeTracker] Error tracking fee:', error);
    }
  }

  /**
   * Queue a DB update with per-token debouncing (matches reference implementation)
   * Max 1 DB write per token per second - latest price wins, volume accumulates
   */
  private queueDbUpdate(
    tokenAddress: string,
    price: number,
    volume: number,
    timestamp: number,
    marketCap: number,
    priceChange1h: number,
    priceChange24h: number,
    bondingCurveData?: BondingCurveData,
    athResult?: AthResult
  ): void {
    const existing = this.pendingDbUpdates.get(tokenAddress);

    if (existing) {
      // Clear existing timeout - we'll create a new one
      clearTimeout(existing.timeout);

      // Accumulate volume, use latest price and timestamp
      existing.price = price;
      existing.volume += volume;
      existing.lastTradeTime = Math.max(existing.lastTradeTime, timestamp);
      existing.marketCap = marketCap;
      existing.priceChange1h = priceChange1h;
      existing.priceChange24h = priceChange24h;
      if (bondingCurveData) {
        existing.bondingCurveData = bondingCurveData;
      }
      // Only update ATH if this is a new ATH (keeps highest value during debounce)
      if (athResult && athResult.isAth) {
        existing.athResult = athResult;
      }

      // Schedule new flush after debounce window
      existing.timeout = setTimeout(() => {
        this.flushTokenDbUpdate(tokenAddress);
      }, this.DB_DEBOUNCE_MS);
    } else {
      // Create new pending update with timeout
      const timeout = setTimeout(() => {
        this.flushTokenDbUpdate(tokenAddress);
      }, this.DB_DEBOUNCE_MS);

      this.pendingDbUpdates.set(tokenAddress, {
        price,
        volume,
        lastTradeTime: timestamp,
        marketCap,
        priceChange1h,
        priceChange24h,
        bondingCurveData,
        athResult,
        timeout,
      });
    }
  }

  /**
   * Flush a single token's pending DB update to Supabase
   * Called by per-token debounce timeout (max 1 write per token per second)
   */
  private async flushTokenDbUpdate(tokenAddress: string): Promise<void> {
    const update = this.pendingDbUpdates.get(tokenAddress);
    if (!update) return;

    // Remove from pending map
    this.pendingDbUpdates.delete(tokenAddress);

    try {
      // Get volume from Redis for accurate 24h total
      const volume24h = await this.redisHelpers.getVolume24h(tokenAddress);

      const now = new Date().toISOString();

      // Build update object with core metrics
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const dbUpdate: Record<string, any> = {
        current_price: update.price,
        market_cap: update.marketCap,
        volume_24h: volume24h,
        price_change_24h: update.priceChange24h,
        price_change_1h: update.priceChange1h,
        last_trade_time: new Date(update.lastTradeTime).toISOString(),
        last_trade_price: update.price,
        last_price_update: now,
      };

      // Add bonding curve data if available (DBC swaps only)
      if (update.bondingCurveData) {
        dbUpdate.bonding_curve_progress = update.bondingCurveData.progress;
        dbUpdate.quote_reserve_amount = update.bondingCurveData.quoteReserveAmount.toString();
        dbUpdate.migration_threshold = update.bondingCurveData.migrationThreshold.toString();
        // Note: We do NOT set is_migrated here - only the MigrationProcessor
        // should set that flag when it detects the actual MIGRATION_DAMM_V2 instruction
      }

      // Add ATH market cap if we have a new ATH (only persist when ATH is broken)
      if (update.athResult && update.athResult.isAth) {
        dbUpdate.ath_market_cap = update.athResult.athMarketCap;
      }

      // Update token with all metrics (matching reference implementation)
      const { error } = await this.supabase
        .from('tokens')
        .update(dbUpdate)
        .eq('address', tokenAddress);

      if (error) {
        console.error('[SwapProcessorService] DB update error for ' + tokenAddress + ':', error.message);
      }
    } catch (error) {
      console.error('[SwapProcessorService] DB flush error for ' + tokenAddress + ':', error);
    }
  }

  /**
   * Flush ALL pending DB updates (used during shutdown)
   * Clears all timeouts and immediately writes all pending updates
   */
  private async flushAllPendingDbUpdates(): Promise<void> {
    if (this.pendingDbUpdates.size === 0) return;

    // Clear all timeouts and collect updates
    const updates = new Map(this.pendingDbUpdates);
    for (const [, update] of updates) {
      clearTimeout(update.timeout);
    }
    this.pendingDbUpdates.clear();

    // Flush all updates in parallel
    const promises = Array.from(updates.keys()).map(async (tokenAddress) => {
      const update = updates.get(tokenAddress)!;
      try {
        const volume24h = await this.redisHelpers.getVolume24h(tokenAddress);
        const now = new Date().toISOString();

        // eslint-disable-next-line @typescript-eslint/no-explicit-any
        const dbUpdate: Record<string, any> = {
          current_price: update.price,
          market_cap: update.marketCap,
          volume_24h: volume24h,
          price_change_24h: update.priceChange24h,
          price_change_1h: update.priceChange1h,
          last_trade_time: new Date(update.lastTradeTime).toISOString(),
          last_trade_price: update.price,
          last_price_update: now,
        };

        if (update.bondingCurveData) {
          dbUpdate.bonding_curve_progress = update.bondingCurveData.progress;
          dbUpdate.quote_reserve_amount = update.bondingCurveData.quoteReserveAmount.toString();
          dbUpdate.migration_threshold = update.bondingCurveData.migrationThreshold.toString();
        }

        await this.supabase
          .from('tokens')
          .update(dbUpdate)
          .eq('address', tokenAddress);
      } catch (error) {
        console.error('[SwapProcessorService] Shutdown flush error for ' + tokenAddress + ':', error);
      }
    });

    await Promise.all(promises);
  }

  /**
   * Publish update to Ably via batch publisher
   * Uses adaptive rate limiting to stay under 45 msg/sec
   * Publishes to tokens:updates channel with TOKEN_UPDATED event
   * Format matches what evcn-launchpad frontend expects
   */
  private async publishAblyUpdate(
    tokenAddress: string,
    price: number,
    volumeUsd: number,
    marketCap: number,
    priceChange1h: number,
    priceChange24h: number,
    bondingCurveData?: BondingCurveData,
    athResult?: AthResult
  ): Promise<void> {
    try {
      // Build updates object
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const updates: Record<string, any> = {
        current_price: price,
        market_cap: marketCap,
        volume_24h: volumeUsd,
        price_change_24h: priceChange24h,
        price_change_1h: priceChange1h,
        last_trade_time: Date.now(),
      };

      // Include bonding curve progress if available (DBC swaps only)
      // Note: is_migrated is NOT set here - only MigrationProcessor sets that
      // when it detects the actual MIGRATION_DAMM_V2 instruction
      if (bondingCurveData) {
        updates.bonding_curve_progress = bondingCurveData.progress;
      }

      // Include ATH market cap data (always include athMarketCap for progress bar)
      if (athResult) {
        updates.ath_market_cap = athResult.athMarketCap;
        // Only include isAth and previousAthMarketCap when a new ATH is reached
        if (athResult.isAth) {
          updates.is_ath = true;
          updates.previous_ath_market_cap = athResult.previousAthMarketCap;
        }
      }

      // Use publishTokenUpdate with correct channel and nested format
      // Frontend expects: { address, updates: {...}, timestamp }
      await this.ablyBatchPublisher.publishTokenUpdate('tokens:updates', {
        address: tokenAddress,
        updates,
      });
    } catch (error) {
      console.error('[SwapProcessorService] Ably publish error:', error);
    }
  }

  /**
   * Queue a featured score update (batched for efficiency)
   * Instead of 2 Redis reads per swap, we batch updates and flush every 100ms
   * This reduces Redis calls by ~80% during high-volume periods
   */
  private queueFeaturedScoreUpdate(tokenAddress: string, lastTradeTime: number): void {
    // Store the latest trade time for this token
    const existing = this.pendingFeaturedScoreUpdates.get(tokenAddress);
    if (!existing || lastTradeTime > existing) {
      this.pendingFeaturedScoreUpdates.set(tokenAddress, lastTradeTime);
    }

    // Schedule flush if not already scheduled
    if (!this.featuredScoreFlushTimeout) {
      this.featuredScoreFlushTimeout = setTimeout(() => {
        this.flushFeaturedScoreUpdates();
      }, this.FEATURED_SCORE_BATCH_INTERVAL_MS);
    }
  }

  /**
   * Flush all pending featured score updates in a single batch
   * Uses pipeline to minimize Redis round trips
   */
  private async flushFeaturedScoreUpdates(): Promise<void> {
    this.featuredScoreFlushTimeout = null;

    if (this.pendingFeaturedScoreUpdates.size === 0) return;

    // Grab all pending updates and clear the map
    const updates = new Map(this.pendingFeaturedScoreUpdates);
    this.pendingFeaturedScoreUpdates.clear();

    try {
      // Batch read all required data with pipelining
      const tokenAddresses = Array.from(updates.keys());

      // Build pipeline for all volume and trader reads
      const readPipeline = this.redis.pipeline();
      for (const tokenAddress of tokenAddresses) {
        readPipeline.get(REDIS_KEYS.volume1h(tokenAddress));
        readPipeline.pfcount(REDIS_KEYS.uniqueTraders(tokenAddress, '1h'));
      }

      const results = await readPipeline.exec();

      // Calculate scores and batch write
      const writePipeline = this.redis.pipeline();
      let hasUpdates = false;

      for (let i = 0; i < tokenAddresses.length; i++) {
        const tokenAddress = tokenAddresses[i];
        const lastTradeTime = updates.get(tokenAddress)!;

        // Extract results (2 results per token: volume, traders)
        const volume1h = parseFloat(String(results[i * 2] || '0')) || 0;
        const uniqueTraders1h = parseInt(String(results[i * 2 + 1] || '0'), 10) || 0;

        // Calculate score components
        const volumeScore = Math.log10(volume1h + 1) * 1000;  // Log scale
        const traderScore = uniqueTraders1h * 50;             // Linear scale

        // Recency boost (0-200 points)
        const minutesAgo = (Date.now() - lastTradeTime) / 60000;
        let recencyBoost = 0;
        if (minutesAgo < 1) recencyBoost = 200;        // < 1 min: massive boost
        else if (minutesAgo < 5) recencyBoost = 150;   // < 5 min: large boost
        else if (minutesAgo < 15) recencyBoost = 100;  // < 15 min: medium boost
        else if (minutesAgo < 60) recencyBoost = 50;   // < 1 hour: small boost
        else {
          // Exponential decay after 1 hour
          const hoursAgo = minutesAgo / 60;
          recencyBoost = Math.max(0, 50 * Math.exp(-0.5 * hoursAgo));
        }

        const score = Math.max(0, volumeScore + traderScore + recencyBoost);

        if (score === 0) {
          writePipeline.zrem(REDIS_KEYS.featuredRanked(), tokenAddress);
        } else {
          writePipeline.zadd(REDIS_KEYS.featuredRanked(), { score, member: tokenAddress });
          hasUpdates = true;
        }
      }

      // Cleanup and set TTL only if we added entries
      if (hasUpdates) {
        writePipeline.zremrangebyrank(REDIS_KEYS.featuredRanked(), 0, -501); // Keep top 500
        writePipeline.expire(REDIS_KEYS.featuredRanked(), REDIS_TTL.FEATURED);
      }

      await writePipeline.exec();
    } catch (error) {
      console.error('[SwapProcessorService] Failed to flush featured scores:', error);
    }
  }

  /**
   * Legacy method - now just queues for batch processing
   * Kept for API compatibility
   */
  private async updateFeaturedScore(
    tokenAddress: string,
    lastTradeTime: number
  ): Promise<void> {
    this.queueFeaturedScoreUpdate(tokenAddress, lastTradeTime);
  }

  /**
   * Check ATH (all-time high) market cap - GET only
   * Returns result with shouldUpdate flag for pipeline SET
   */
  private async checkAth(tokenAddress: string, marketCap: number): Promise<AthResult & { shouldUpdate: boolean }> {
    try {
      const athKey = REDIS_KEYS.athMarketCap(tokenAddress);
      const currentAthStr = await this.redis.get<string>(athKey);

      if (currentAthStr) {
        const previousAthMarketCap = parseFloat(currentAthStr);

        if (marketCap > previousAthMarketCap) {
          // New ATH - needs update in pipeline
          return {
            isAth: true,
            athMarketCap: marketCap,
            previousAthMarketCap,
            shouldUpdate: true,
          };
        } else {
          // Not a new ATH
          return {
            isAth: false,
            athMarketCap: previousAthMarketCap,
            previousAthMarketCap: null,
            shouldUpdate: false,
          };
        }
      } else {
        // First trade - needs update in pipeline
        return {
          isAth: true,
          athMarketCap: marketCap,
          previousAthMarketCap: null,
          shouldUpdate: true,
        };
      }
    } catch (error) {
      console.error('[SwapProcessorService] ATH check error:', error);
      return {
        isAth: false,
        athMarketCap: marketCap,
        previousAthMarketCap: null,
        shouldUpdate: false,
      };
    }
  }

  /**
   * Get SOL price via Jupiter API (60s TTL, singleton cache)
   */
  private async getSolPrice(): Promise<number> {
    return solPriceCache.getPrice();
  }

  /**
   * Get token info with two-tier caching:
   * 1. Local in-memory cache (10s TTL) - fastest, per-instance
   * 2. Redis cache (60s TTL) - shared across all instances
   * 3. Supabase (fallback) - source of truth
   *
   * This reduces Supabase load by ~95% while maintaining data consistency
   */
  private async getTokenInfo(tokenAddress: string): Promise<TokenInfoCache | null> {
    const now = Date.now();

    // TIER 1: Check local in-memory cache first (fastest)
    const localCached = this.localTokenCache.get(tokenAddress);
    if (localCached && now - localCached.cachedAt < this.LOCAL_CACHE_TTL_MS) {
      return localCached;
    }

    // TIER 2: Check Redis cache (shared across instances)
    try {
      const redisCached = await this.redis.get<TokenInfoCache>(REDIS_KEYS.tokenMetadata(tokenAddress));
      if (redisCached) {
        // Update local cache from Redis
        const localEntry: LocalTokenInfoCache = {
          ...redisCached,
          cachedAt: now,
        };
        this.localTokenCache.set(tokenAddress, localEntry);
        this.cleanupLocalCacheIfNeeded();
        return redisCached;
      }
    } catch (error) {
      // Redis error - fall through to Supabase
      console.error('[SwapProcessorService] Redis cache error:', error);
    }

    // TIER 3: Fetch from Supabase with retry
    try {
      const { data } = await withRetry(
        async () => {
          const result = await this.supabase
            .from('tokens')
            .select('address, supply, decimals, creator_wallet, name, symbol, metadata')
            .eq('address', tokenAddress)
            .single();
          if (result.error && result.error.code !== 'PGRST116') throw result.error;
          return result;
        },
        { context: `getTokenInfo(${tokenAddress.substring(0, 8)})` }
      );

      if (!data) return null;

      // Create token info (supply as string for JSON serialization)
      const tokenInfo: TokenInfoCache = {
        address: data.address,
        supply: data.supply || '1000000000000000',
        decimals: data.decimals || 6,
        creatorWallet: data.creator_wallet,
        name: data.name,
        symbol: data.symbol,
        logo: data.metadata?.logo,
      };

      // Store in Redis (shared cache, 60s TTL) - don't await to avoid blocking
      this.redis.set(REDIS_KEYS.tokenMetadata(tokenAddress), tokenInfo, { ex: this.REDIS_CACHE_TTL_SEC })
        .catch(err => console.error('[SwapProcessorService] Redis set error:', err));

      // Store in local cache
      const localEntry: LocalTokenInfoCache = {
        ...tokenInfo,
        cachedAt: now,
      };
      this.localTokenCache.set(tokenAddress, localEntry);
      this.cleanupLocalCacheIfNeeded();

      return tokenInfo;
    } catch (error) {
      console.error('[SwapProcessorService] Error fetching token info:', error);
      return localCached || null; // Return stale local cache on error
    }
  }

  /**
   * Cleanup local cache if it exceeds max size
   * Removes oldest 100 entries
   */
  private cleanupLocalCacheIfNeeded(): void {
    if (this.localTokenCache.size > this.LOCAL_CACHE_MAX_SIZE) {
      const entries = Array.from(this.localTokenCache.entries());
      entries.sort((a, b) => a[1].cachedAt - b[1].cachedAt);
      for (let i = 0; i < 100 && i < entries.length; i++) {
        this.localTokenCache.delete(entries[i][0]);
      }
    }
  }

  /**
   * Check if we should set EXPIRE on this swap
   * Returns true every EXPIRE_OPTIMIZATION_INTERVAL swaps per token
   */
  private shouldSetExpire(tokenAddress: string): boolean {
    const count = (this.expireCounters.get(tokenAddress) || 0) + 1;
    this.expireCounters.set(tokenAddress, count);

    if (count >= this.EXPIRE_OPTIMIZATION_INTERVAL) {
      this.expireCounters.set(tokenAddress, 0);
      return true;
    }
    return false;
  }

  private cleanupProcessedSignatures(): void {
    const now = Date.now();
    const cutoff = now - this.DEDUP_WINDOW_MS;

    for (const [sig, entry] of this.processedSignatures) {
      if (entry.timestamp < cutoff) {
        this.processedSignatures.delete(sig);
      }
    }
  }

  private handleConsumerError(error: Error): void {
    console.error('[SwapProcessorService] Kinesis consumer error:', error);
  }

  private logStats(): void {
    const uptimeMs = Date.now() - this.stats.startTime;
    const uptimeMin = Math.floor(uptimeMs / 60000);

    console.log(
      '[SwapProcessorService] Stats | Uptime: ' + uptimeMin + 'm | ' +
      'Records: ' + this.stats.recordsReceived + ' | ' +
      'Parsed: ' + this.stats.swapsParsed + ' | ' +
      'Processed: ' + this.stats.swapsProcessed + ' | ' +
      'Filtered: ' + this.stats.swapsFiltered + ' | ' +
      'Errors: ' + (this.stats.parseErrors + this.stats.processErrors)
    );
  }

  async stop(): Promise<void> {
    console.log('[SwapProcessorService] Stopping...');

    // Publish service offline status
    await publishServiceStatusBatched('swap-processor', 'offline');

    if (this.statsInterval) {
      clearInterval(this.statsInterval);
      this.statsInterval = null;
    }

    // Clear featured score flush timeout and flush immediately
    if (this.featuredScoreFlushTimeout) {
      clearTimeout(this.featuredScoreFlushTimeout);
      this.featuredScoreFlushTimeout = null;
    }
    await this.flushFeaturedScoreUpdates();

    // Final flush of all pending DB updates (clears timeouts and writes immediately)
    await this.flushAllPendingDbUpdates();

    // Flush pending fees and stop fee tracker
    await this.feeTracker.shutdown();

    // Flush any pending Ably batches
    await flushAllBatches();

    // Flush CloudWatch metrics
    await flushMetrics();

    this.consumer.stop();

    if (this.healthServer) {
      this.healthServer.close();
      this.healthServer = null;
    }

    this.isRunning = false;
    console.log('[SwapProcessorService] Stopped');
  }
}

/**
 * Main entry point with Leader Election for Zero-Downtime Deployments
 *
 * Flow:
 * 1. Initialize Redis and leader election
 * 2. Wait for leadership (blocks until acquired)
 * 3. Start the service
 * 4. On shutdown: release leadership first, then cleanup
 */
async function main(): Promise<void> {
  console.log('[SwapProcessor] Starting with zero-downtime deployment support...');

  // Initialize config and Redis early (needed for leader election)
  const config = loadConfig();
  const redis = createRedisClient({
    url: config.redis.url,
    token: config.redis.token,
  });

  // Initialize leader election
  const leaderElection = new LeaderElection({
    serviceName: 'swap-processor',
    redis,
    lockTtlSeconds: 30,
    heartbeatIntervalMs: 10000,
    maxWaitMs: 300000, // 5 minutes max wait
    onLeadershipLost: () => {
      console.error('[SwapProcessor] CRITICAL: Lost leadership unexpectedly!');
      console.error('[SwapProcessor] Another instance may have taken over. Exiting...');
      process.exit(1);
    },
  });

  // Wait for leadership before starting
  console.log('[SwapProcessor] Waiting for leadership...');
  const acquired = await leaderElection.waitForLeadership();

  if (!acquired) {
    console.error('[SwapProcessor] Failed to acquire leadership within timeout. Exiting...');
    process.exit(1);
  }

  console.log('[SwapProcessor] Leadership acquired! Starting service...');

  // Now create and start the service
  const service = new SwapProcessorService();

  // Setup graceful shutdown
  const gracefulShutdown = new GracefulShutdown({
    totalTimeoutMs: 60000,
    enableLogging: true,
  });

  // Register shutdown tasks in order
  gracefulShutdown.register({
    name: 'Stop Kinesis consumer',
    priority: SHUTDOWN_PRIORITIES.STOP_ACCEPTING,
    handler: async () => {
      // Service.stop() handles this
    },
  });

  gracefulShutdown.register({
    name: 'Release leadership',
    priority: SHUTDOWN_PRIORITIES.RELEASE_LEADERSHIP,
    handler: async () => {
      await leaderElection.releaseLock();
    },
  });

  gracefulShutdown.register({
    name: 'Stop service and flush data',
    priority: SHUTDOWN_PRIORITIES.FLUSH_WRITES,
    handler: async () => {
      await service.stop();
    },
  });

  // Setup signal handlers
  setupSignalHandlers(gracefulShutdown, true);

  try {
    await service.start();
    console.log('[SwapProcessor] Service started successfully with leader election');
  } catch (error) {
    console.error('Failed to start Swap Processor Service:', error);
    await leaderElection.releaseLock();
    process.exit(1);
  }
}

main();
