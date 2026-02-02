/**
 * Token Processor Service
 *
 * EC2 service that:
 * 1. Consumes token creation transactions from Kinesis (meteora-tokens stream)
 * 2. Parses and validates token creations using IDL-based extraction
 * 3. Extracts metadata from DBC instruction data (name, symbol, uri)
 * 4. Extracts addresses from DBC instruction accounts (token, creator, pool)
 * 5. Saves to Supabase database
 * 6. Adds pool-to-token mapping to Redis
 * 7. Publishes TOKEN_CREATED event to Ably
 *
 * Architecture:
 * Kinesis (meteora-tokens) -> Consumer -> Parser -> Processor -> Supabase + Redis + Ably
 */

import { createServer, IncomingMessage, ServerResponse } from 'http';
import { createClient } from '@supabase/supabase-js';
import { PublicKey } from '@solana/web3.js';
import bs58 from 'bs58';
import {
  createRedisClient,
  RedisHelpers,
  loadConfig,
  METEORA_DBC_PROGRAM_ID,
  INSTRUCTION_DISCRIMINATORS,
  publishTokenCreatedBatched,
  flushAllBatches,
  recordTokensCreated,
  recordErrors,
  flushMetrics,
  LeaderElection,
  GracefulShutdown,
  setupSignalHandlers,
  SHUTDOWN_PRIORITIES,
} from './lib/index.js';
import { KinesisConsumer, KinesisRecord } from './kinesis-consumer.js';

/**
 * EvtInitializePool discriminator: sha256("event:EvtInitializePool")[:8]
 */
const EVT_INITIALIZE_POOL_DISCRIMINATOR = Buffer.from([228, 50, 246, 85, 203, 66, 134, 37]);

/**
 * DBC Config Address Mapping
 * Maps config addresses to fee tier (in basis points) and grace period status
 */
const DBC_CONFIG_MAP: Record<string, { feeTier: number; hasGracePeriod: boolean }> = {
  // Linear configs (no grace period)
  'F3iBTewVPBjNHTqiXWUdQxAw2rPSzgrkyvTppxF5bnPD': { feeTier: 365, hasGracePeriod: false },  // 0.25% displayed (3.65% on-chain)
  'DTA485KTDLpvUASt4XRbjcuzDWjXHiasDV8DYFB2KpYZ': { feeTier: 440, hasGracePeriod: false },  // 1% displayed (4.4% on-chain)
  'DJMgP6zMep9aRoZT7fdJU4w4qoBBbmeKTWbMwzntrfsR': { feeTier: 540, hasGracePeriod: false },  // 2% displayed (5.4% on-chain)
  'DcFx1WQLURXnZjG7cEG6HFEuCmzsuqc2JqVEWuGJ1kNo': { feeTier: 640, hasGracePeriod: false },  // 3% displayed (6.4% on-chain)
  'Ed4KZjCu8cPifvpyJHUgtdfogjkz2P9SHzt5V2ar5nsb': { feeTier: 740, hasGracePeriod: false },  // 4% displayed (7.4% on-chain)
  '8dtd6ydKDGJW6FybApX7LabXheW2dwmkDYfFnJDDu3m2': { feeTier: 840, hasGracePeriod: false },  // 5% displayed (8.4% on-chain)

  // Exponential configs (50% cliff → target, has grace period)
  '3YRFtXde126J27ibgiEEMDUsPVT7WfU6u7Kx3VTDi6YP': { feeTier: 365, hasGracePeriod: true },   // 0.25% displayed (50% → 3.65% on-chain)
  '5SGn7EQEVi4gvSat53qHpSH6mAmanf2omTm2sponhDWV': { feeTier: 440, hasGracePeriod: true },   // 1% displayed (50% → 4.4% on-chain)
  'Gw4N2SzcuR8y59huj2yiVyAH9obpnfBDLfxXh5xTpXVS': { feeTier: 540, hasGracePeriod: true },   // 2% displayed (50% → 5.4% on-chain)
  '85tQhNkqfVQwjeqqoSJCWKJSbTRf2NAcpnVRD9P3HdBi': { feeTier: 640, hasGracePeriod: true },   // 3% displayed (50% → 6.4% on-chain)
  '7WDHbEFW4AQeVokwTzquUPhj2xJz7BniJm7GhHPZ5azt': { feeTier: 740, hasGracePeriod: true },   // 4% displayed (50% → 7.4% on-chain)
  '3zrEUHPvG79wacUjtiGcRBzrk4qWQhVUjCkGAyJYesnR': { feeTier: 840, hasGracePeriod: true },   // 5% displayed (50% → 8.4% on-chain)
};

/**
 * Decoded EvtInitializePool event
 */
interface EvtInitializePool {
  pool: string;
  config: string;
  creator: string;
  baseMint: string;
  poolType: number;
  activationPoint: bigint;
}

interface TokenCreationResult {
  tokenAddress: string;
  poolAddress?: string;
  creatorWallet: string;
  name: string;
  symbol: string;
  decimals: number;
  supply: bigint;
  txSignature: string;
  metadata: {
    metaplex_uri?: string;
    description?: string;
    logo?: string;
  };
  graceModeEnabled?: boolean;
  feeTierBp?: number;
  // Project token fields
  tokenType: 'meme' | 'project';
  category?: string;
  industry?: string;
  stage?: string;
  roadmap?: RoadmapMilestone[];
  vestingConfig?: VestingConfig | null;
  graduationThreshold?: number | null;
}

/**
 * Roadmap milestone structure from project_tokens_pending
 */
interface RoadmapMilestone {
  id: string;
  title: string;
  targetDate: string;
  status: 'planned' | 'in_progress' | 'completed';
  description: string;
}

/**
 * Vesting configuration from project_tokens_pending
 */
interface VestingConfig {
  enabled: boolean;
  vestingPercentage: number;
  vestingDuration: number;
  vestingDurationUnit: string;
  unlockSchedule: string;
  cliffEnabled: boolean;
  cliffDuration: number;
  cliffDurationUnit: string;
  cliffPercentage: number;
}

/**
 * Pending project token data from project_tokens_pending table
 */
interface PendingProjectToken {
  mint_pubkey: string;
  roadmap: RoadmapMilestone[];
  vesting_config: VestingConfig | null;
  graduation_threshold: number | null;
  grace_mode: boolean | null;
  fee_tier_bps: number | null;
}

/**
 * Metadata JSON from token URI for project tokens
 */
interface ProjectTokenMetadata {
  name?: string;
  symbol?: string;
  description?: string;
  image?: string;
  website?: string;
  twitter?: string;
  telegram?: string;
  createdOn?: string;
  tokenType?: 'project' | 'meme';
  category?: string;
  industry?: string;
  stage?: string;
}

interface ServiceStats {
  recordsReceived: number;
  tokensParsed: number;
  tokensProcessed: number;
  parseErrors: number;
  processErrors: number;
  startTime: number;
}

/**
 * New stream-gateway output format
 * Account keys are already base58-encoded and merged (static + ALT addresses)
 */
interface StreamGatewayPayload {
  slot: number;
  signature: string;  // base58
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
      data: string;
    }>;
  }>;
  logMessages?: string[];  // Only present for token creations
}

class TokenProcessorService {
  private consumer: KinesisConsumer;
  private supabase: ReturnType<typeof createClient>;
  private redis: ReturnType<typeof createRedisClient>;
  private redisHelpers: RedisHelpers;
  private stats: ServiceStats;
  private isRunning = false;
  private statsInterval: NodeJS.Timeout | null = null;
  private healthServer: ReturnType<typeof createServer> | null = null;
  private readonly healthPort = parseInt(process.env.HEALTH_PORT || '3002');

  constructor() {
    const config = loadConfig();

    // Initialize Kinesis consumer
    this.consumer = new KinesisConsumer({
      streamName: process.env.KINESIS_TOKENS_STREAM || 'meteora-tokens-dev',
      region: process.env.AWS_REGION || 'us-east-1',
      batchSize: 100,
      pollIntervalMs: 500,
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
      tokensParsed: 0,
      tokensProcessed: 0,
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
        console.log(`[TokenProcessorService] Health server listening on port ${this.healthPort}`);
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

    console.log('[TokenProcessorService] Starting...');

    // Start health server first so EC2 health checks pass
    await this.startHealthServer();

    // Start Kinesis consumer (has retry logic)
    await this.consumer.start();

    this.isRunning = true;

    // Start periodic stats logging
    this.statsInterval = setInterval(() => this.logStats(), 60000);

    console.log('[TokenProcessorService] Started successfully');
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
      // Decode the record data
      const payload = record.data.toString('utf-8');
      const txData = JSON.parse(payload);

      // Parse the token creation
      const tokenResult = await this.parseTokenCreation(txData);
      if (!tokenResult) {
        return; // Not a valid token creation
      }

      this.stats.tokensParsed++;

      const tokenTypeLabel = tokenResult.tokenType === 'project' ? 'PROJECT' : 'MEME';
      console.log(`[TokenProcessorService] Processing ${tokenTypeLabel} token: ${tokenResult.name} (${tokenResult.symbol}) - ${tokenResult.tokenAddress}`);

      // Save to database
      await this.saveTokenToDatabase(tokenResult);

      // For project tokens, delete the pending record after successful save
      if (tokenResult.tokenType === 'project') {
        await this.deletePendingProjectToken(tokenResult.tokenAddress);
      }

      // Add pool mapping to Redis
      if (tokenResult.poolAddress) {
        await this.redisHelpers.setPoolToToken(tokenResult.poolAddress, tokenResult.tokenAddress);
        console.log(`[TokenProcessorService] Pool mapping: ${tokenResult.poolAddress} -> ${tokenResult.tokenAddress}`);
      }

      // Add to platform tokens set
      await this.redisHelpers.addPlatformToken(tokenResult.tokenAddress);

      // Publish to Ably for real-time frontend updates
      const launchTimestamp = tokenResult.graceModeEnabled ? new Date().toISOString() : null;

      // Build Ably event - only include project fields for project tokens
      const ablyEvent: Parameters<typeof publishTokenCreatedBatched>[0] = {
        address: tokenResult.tokenAddress,
        name: tokenResult.name,
        symbol: tokenResult.symbol,
        creator_wallet: tokenResult.creatorWallet,
        logo: tokenResult.metadata.logo,
        timestamp: Date.now(),
        // Grace period info for frontend
        grace_mode_enabled: tokenResult.graceModeEnabled ?? false,
        fee_tier_bp: tokenResult.feeTierBp ?? null,
        launch_timestamp: launchTimestamp,
      };

      // Only add project token fields for project tokens
      if (tokenResult.tokenType === 'project') {
        ablyEvent.token_type = 'project';
        ablyEvent.category = tokenResult.category;
        ablyEvent.industry = tokenResult.industry;
        ablyEvent.stage = tokenResult.stage;
      }

      await publishTokenCreatedBatched(ablyEvent);
      console.log(`[TokenProcessorService] Token saved and published to Ably: ${tokenResult.tokenAddress} (type: ${tokenResult.tokenType}, grace: ${tokenResult.graceModeEnabled ?? false})`);

      this.stats.tokensProcessed++;

      // Record CloudWatch metric
      recordTokensCreated(1);

    } catch (error) {
      this.stats.processErrors++;
      recordErrors(1);
      console.error('[TokenProcessorService] Error processing record:', error);
    }
  }


  /**
   * Check if instruction data matches a discriminator
   */
  private matchesDiscriminator(data: Buffer, discriminator: readonly number[]): boolean {
    if (data.length < 8) return false;
    for (let i = 0; i < 8; i++) {
      if (data[i] !== discriminator[i]) return false;
    }
    return true;
  }

  /**
   * Decode EvtInitializePool event from raw data
   *
   * Event layout:
   * - discriminator (8 bytes)
   * - pool (32 bytes)
   * - config (32 bytes)
   * - creator (32 bytes)
   * - base_mint (32 bytes)
   * - pool_type (1 byte)
   * - activation_point (8 bytes)
   */
  private decodeEvtInitializePool(data: Buffer): EvtInitializePool | null {
    try {
      // Check discriminator (first 8 bytes)
      const discriminator = data.subarray(0, 8);
      if (!discriminator.equals(EVT_INITIALIZE_POOL_DISCRIMINATOR)) {
        return null;
      }

      // Minimum size: 8 + 32 + 32 + 32 + 32 + 1 + 8 = 145 bytes
      if (data.length < 145) {
        return null;
      }

      let offset = 8;

      // pool (32 bytes)
      const pool = new PublicKey(data.subarray(offset, offset + 32)).toBase58();
      offset += 32;

      // config (32 bytes)
      const config = new PublicKey(data.subarray(offset, offset + 32)).toBase58();
      offset += 32;

      // creator (32 bytes)
      const creator = new PublicKey(data.subarray(offset, offset + 32)).toBase58();
      offset += 32;

      // base_mint (32 bytes)
      const baseMint = new PublicKey(data.subarray(offset, offset + 32)).toBase58();
      offset += 32;

      // pool_type (u8)
      const poolType = data.readUInt8(offset);
      offset += 1;

      // activation_point (u64)
      const activationPoint = data.readBigUInt64LE(offset);

      return { pool, config, creator, baseMint, poolType, activationPoint };
    } catch {
      return null;
    }
  }

  /**
   * Extract EvtInitializePool from transaction inner instructions
   * Tries both direct decode and with 8-byte CPI wrapper skip
   */
  private extractInitializePoolEvent(tx: StreamGatewayPayload): EvtInitializePool | null {
    const innerInstructions = tx.innerInstructions || [];

    for (const innerIx of innerInstructions) {
      if (!innerIx.instructions) continue;

      for (const instruction of innerIx.instructions) {
        if (!instruction.data) continue;

        // Decode instruction data (base64 from stream-gateway)
        let dataBuffer: Buffer;
        try {
          dataBuffer = Buffer.from(instruction.data, 'base64');
        } catch {
          try {
            dataBuffer = Buffer.from(bs58.decode(instruction.data));
          } catch {
            continue;
          }
        }

        // Try direct decode
        let event = this.decodeEvtInitializePool(dataBuffer);
        if (event) return event;

        // Try with 8-byte CPI wrapper skip
        if (dataBuffer.length > 8) {
          event = this.decodeEvtInitializePool(dataBuffer.subarray(8));
          if (event) return event;
        }
      }
    }

    return null;
  }

  /**
   * Extract metadata from DBC instruction data
   *
   * From DBC IDL, the InitializePoolParameters struct contains:
   * - name: String (u32 length prefix + bytes)
   * - symbol: String (u32 length prefix + bytes)
   * - uri: String (u32 length prefix + bytes)
   * - base_token_amount: u64
   * - quote_token_amount: u64
   * - activation_point: Option<u64>
   */
  private extractMetadataFromInstruction(data: Buffer): {
    name?: string;
    symbol?: string;
    uri?: string;
  } | null {
    try {
      if (data.length < 20) return null;

      let offset = 8; // Skip discriminator

      // Read name
      if (offset + 4 > data.length) return null;
      const nameLen = data.readUInt32LE(offset);
      offset += 4;
      if (offset + nameLen > data.length || nameLen > 100) return null;
      const name = data.subarray(offset, offset + nameLen).toString('utf8').trim();
      offset += nameLen;

      // Read symbol
      if (offset + 4 > data.length) return null;
      const symbolLen = data.readUInt32LE(offset);
      offset += 4;
      if (offset + symbolLen > data.length || symbolLen > 20) return null;
      const symbol = data.subarray(offset, offset + symbolLen).toString('utf8').trim();
      offset += symbolLen;

      // Read URI
      let uri: string | undefined;
      if (offset + 4 <= data.length) {
        const uriLen = data.readUInt32LE(offset);
        offset += 4;
        if (uriLen > 0 && uriLen < 500 && offset + uriLen <= data.length) {
          uri = data.subarray(offset, offset + uriLen).toString('utf8').trim();
        }
      }

      if (!name || !symbol) return null;

      return { name, symbol, uri };
    } catch (error) {
      console.error('[TokenProcessorService] Error extracting metadata from instruction:', error);
      return null;
    }
  }

  /**
   * Parse token creation from transaction data using IDL-based extraction
   *
   * From DBC IDL (initialize_virtual_pool_with_spl_token):
   * - Account index 2: creator (signer)
   * - Account index 3: base_mint (writable + signer) - This is the token mint
   * - Account index 5: pool (writable)
   */
  private async parseTokenCreation(txData: unknown): Promise<TokenCreationResult | null> {
    try {
      const tx = txData as StreamGatewayPayload;

      // Validate required fields - new format has success boolean instead of meta.err
      if (!tx.accountKeys || !tx.instructions) {
        return null;
      }
      if (!tx.success) {
        return null;
      }

      // Account keys are already base58-encoded and merged (static + ALT)
      const accountKeys = tx.accountKeys;
      const instructions = tx.instructions;

      // Find the DBC InitializeVirtualPoolWithSplToken instruction
      for (const ix of instructions) {
        const programId = accountKeys[ix.programIndex];

        // Check if this is the DBC program
        if (programId !== METEORA_DBC_PROGRAM_ID.toBase58()) {
          continue;
        }

        // Decode instruction data - it's base64 from our stream-gateway
        let dataBuffer: Buffer;
        try {
          dataBuffer = Buffer.from(ix.data, 'base64');
        } catch {
          // Try bs58 as fallback
          try {
            dataBuffer = Buffer.from(bs58.decode(ix.data));
          } catch {
            continue;
          }
        }

        // Check if this is InitializeVirtualPoolWithSplToken
        if (!this.matchesDiscriminator(dataBuffer, INSTRUCTION_DISCRIMINATORS.INITIALIZE_POOL_SPL)) {
          continue;
        }

        console.log(`[TokenProcessorService] Found InitializeVirtualPoolWithSplToken instruction`);

        // Extract addresses from instruction accounts using IDL indices
        const ixAccounts = ix.accountIndexes || [];

        if (ixAccounts.length < 6) {
          console.log(`[TokenProcessorService] Not enough accounts in instruction: ${ixAccounts.length}`);
          continue;
        }

        // Extract creator wallet (index 2)
        const creatorWallet = accountKeys[ixAccounts[2]];
        if (!creatorWallet) {
          console.log(`[TokenProcessorService] Could not extract creator wallet`);
          continue;
        }

        // Extract token mint (index 3)
        const tokenAddress = accountKeys[ixAccounts[3]];
        if (!tokenAddress) {
          console.log(`[TokenProcessorService] Could not extract token address`);
          continue;
        }

        // Extract pool address (index 5)
        const poolAddress = accountKeys[ixAccounts[5]];
        if (!poolAddress) {
          console.log(`[TokenProcessorService] Could not extract pool address`);
          continue;
        }

        // Extract metadata from instruction data
        const metadata = this.extractMetadataFromInstruction(dataBuffer);

        // Use token address as fallback for name/symbol if extraction fails
        const name = metadata?.name || `Token ${tokenAddress.slice(0, 8)}`;
        const symbol = metadata?.symbol || tokenAddress.slice(0, 4).toUpperCase();
        const uri = metadata?.uri;

        console.log(`[TokenProcessorService] Extracted: token=${tokenAddress}, creator=${creatorWallet}, pool=${poolAddress}`);
        console.log(`[TokenProcessorService] Metadata: name="${name}", symbol="${symbol}", uri=${uri ? 'present' : 'none'}`);

        // Signature is already base58 in new format
        const txSignature = tx.signature || 'unknown';

        // Fetch metadata from URI (includes project token fields)
        let uriMetadata: ProjectTokenMetadata = {};
        if (uri) {
          try {
            uriMetadata = await this.fetchMetadataFromUri(uri);
            if (uriMetadata.image) {
              console.log(`[TokenProcessorService] Fetched logo from URI`);
            }
          } catch {
            // Non-critical - will continue without URI metadata
          }
        }

        // Check if this is a project token
        // Only look up pending data if metadata indicates it's a project token
        // This ensures meme tokens have ZERO additional latency
        let pendingData: PendingProjectToken | null = null;
        const isProjectFromMetadata = uriMetadata.tokenType === 'project';

        if (isProjectFromMetadata) {
          pendingData = await this.lookupPendingProjectToken(tokenAddress);
          console.log(`[TokenProcessorService] Detected PROJECT token: ${tokenAddress}`);
          if (pendingData) {
            console.log(`[TokenProcessorService] Found pending data with roadmap: ${pendingData.roadmap?.length || 0} milestones`);
          } else {
            console.warn(`[TokenProcessorService] Project token without pending data - metadata only`);
          }
        }

        const tokenType: 'meme' | 'project' = isProjectFromMetadata ? 'project' : 'meme';

        // All DBC tokens are 6 decimals, 1 billion supply
        const decimals = 6;
        const supply = BigInt(1_000_000_000) * BigInt(Math.pow(10, decimals));

        // Extract EvtInitializePool event for config/grace period detection
        const initEvent = this.extractInitializePoolEvent(tx);
        let graceModeEnabled: boolean | undefined;
        let feeTierBp: number | undefined;

        // For project tokens, use grace_mode and fee_tier_bps from pending data
        // For meme tokens, use config from DBC_CONFIG_MAP
        if (isProjectFromMetadata && pendingData) {
          graceModeEnabled = pendingData.grace_mode ?? false;
          feeTierBp = pendingData.fee_tier_bps ?? 100; // Default to 1% (100 bps)
          console.log(`[TokenProcessorService] Project token grace config: grace=${graceModeEnabled}, fee=${feeTierBp}bp`);
        } else if (initEvent) {
          const configInfo = DBC_CONFIG_MAP[initEvent.config];
          if (configInfo) {
            graceModeEnabled = configInfo.hasGracePeriod;
            feeTierBp = configInfo.feeTier;
            console.log(`[TokenProcessorService] Config: ${initEvent.config} | Fee: ${feeTierBp}bp | Grace: ${graceModeEnabled}`);
          } else {
            console.warn(`[TokenProcessorService] Unknown DBC config: ${initEvent.config}`);
          }
        } else {
          console.log(`[TokenProcessorService] No EvtInitializePool event found`);
        }

        return {
          tokenAddress,
          poolAddress,
          creatorWallet,
          name,
          symbol,
          decimals,
          supply,
          txSignature,
          metadata: {
            metaplex_uri: uri,
            description: uriMetadata.description,
            logo: uriMetadata.image,
          },
          graceModeEnabled,
          feeTierBp,
          // Project token fields
          tokenType,
          category: uriMetadata.category,
          industry: uriMetadata.industry,
          stage: uriMetadata.stage,
          roadmap: pendingData?.roadmap || [],
          vestingConfig: pendingData?.vesting_config || null,
          graduationThreshold: pendingData?.graduation_threshold || null,
        };
      }

      // No matching DBC instruction found
      return null;
    } catch (error) {
      console.error('[TokenProcessorService] Failed to parse token creation:', error);
      this.stats.parseErrors++;
      return null;
    }
  }

  /**
   * Fetch metadata from URI (Metaplex JSON)
   * Returns full project token metadata if available
   */
  private async fetchMetadataFromUri(uri: string): Promise<ProjectTokenMetadata> {
    try {
      // Convert IPFS/Arweave URI to HTTP gateway
      let httpUri = uri;
      if (uri.startsWith('ipfs://')) {
        httpUri = `https://YOUR_IPFS_GATEWAY/ipfs/${uri.slice(7)}`;
      } else if (uri.includes('ipfs.io/ipfs/')) {
        // Convert ipfs.io URLs to our faster gateway
        const cid = uri.split('ipfs.io/ipfs/')[1];
        if (cid) {
          httpUri = `https://YOUR_IPFS_GATEWAY/ipfs/${cid}`;
        }
      } else if (uri.startsWith('ar://')) {
        httpUri = `https://arweave.net/${uri.slice(5)}`;
      }

      // Handle data URIs
      if (uri.startsWith('data:application/json;base64,')) {
        const base64Data = uri.replace('data:application/json;base64,', '');
        const jsonString = Buffer.from(base64Data, 'base64').toString('utf-8');
        const data = JSON.parse(jsonString) as ProjectTokenMetadata;
        return {
          description: data.description,
          image: data.image,
          tokenType: data.tokenType,
          category: data.category,
          industry: data.industry,
          stage: data.stage,
          website: data.website,
          twitter: data.twitter,
          telegram: data.telegram,
        };
      }

      if (uri.startsWith('data:image/')) {
        // URI is directly an image
        return { image: uri };
      }

      if (!httpUri.startsWith('http://') && !httpUri.startsWith('https://')) {
        return {};
      }

      const response = await fetch(httpUri, {
        signal: AbortSignal.timeout(5000), // 5 second timeout
      });

      if (!response.ok) {
        return {};
      }

      // Check content type
      const contentType = response.headers.get('content-type') || '';
      if (contentType.startsWith('image/')) {
        return { image: uri };
      }

      try {
        const data = (await response.json()) as ProjectTokenMetadata;
        return {
          description: data.description,
          image: data.image,
          tokenType: data.tokenType,
          category: data.category,
          industry: data.industry,
          stage: data.stage,
          website: data.website,
          twitter: data.twitter,
          telegram: data.telegram,
        };
      } catch {
        // Check if URL looks like an image
        const imageExtensions = ['.png', '.jpg', '.jpeg', '.gif', '.svg', '.webp'];
        if (imageExtensions.some(ext => uri.toLowerCase().includes(ext))) {
          return { image: uri };
        }
        return {};
      }
    } catch {
      return {};
    }
  }

  /**
   * Look up pending project token data from project_tokens_pending table
   */
  private async lookupPendingProjectToken(mintAddress: string): Promise<PendingProjectToken | null> {
    try {
      const { data, error } = await this.supabase
        .from('project_tokens_pending')
        .select('mint_pubkey, roadmap, vesting_config, graduation_threshold, grace_mode, fee_tier_bps')
        .eq('mint_pubkey', mintAddress)
        .limit(1)
        .single();

      if (error || !data) {
        return null;
      }

      return data as PendingProjectToken;
    } catch (error) {
      console.error('[TokenProcessorService] Error looking up pending project token:', error);
      return null;
    }
  }

  /**
   * Delete pending project token record after successful token creation
   */
  private async deletePendingProjectToken(mintAddress: string): Promise<void> {
    try {
      const { error } = await this.supabase
        .from('project_tokens_pending')
        .delete()
        .eq('mint_pubkey', mintAddress);

      if (error) {
        console.error('[TokenProcessorService] Error deleting pending project token:', error);
      } else {
        console.log(`[TokenProcessorService] Deleted pending project token record for ${mintAddress}`);
      }
    } catch (error) {
      console.error('[TokenProcessorService] Error deleting pending project token:', error);
    }
  }

  /**
   * Save token to Supabase database
   */
  private async saveTokenToDatabase(token: TokenCreationResult): Promise<void> {
    // Look up creator user ID by wallet address
    let creatorUserId: string | null = null;
    const { data: user } = await this.supabase
      .from('users')
      .select('id')
      .eq('wallet_address', token.creatorWallet)
      .single() as { data: { id: string } | null; error: unknown };

    if (user) {
      creatorUserId = user.id;
    }

    // Prepare base insert data (unchanged for meme tokens)
    const insertData: Record<string, unknown> = {
      address: token.tokenAddress,
      name: token.name,
      symbol: token.symbol,
      decimals: token.decimals,
      supply: token.supply.toString(),
      creator_wallet: token.creatorWallet,
      creator_user_id: creatorUserId,
      metadata: token.metadata,
      is_active: true,
      is_verified: false,
      pool_address: token.poolAddress || null,
      grace_mode_enabled: token.graceModeEnabled,
      fee_tier_bp: token.feeTierBp,
      launch_timestamp: token.graceModeEnabled !== undefined ? new Date().toISOString() : null,
    };

    // Only add project token fields for project tokens
    // This ensures meme tokens use the exact same insert as before
    if (token.tokenType === 'project') {
      insertData.token_type = 'project';
      insertData.category = token.category || null;
      insertData.industry = token.industry || null;
      insertData.stage = token.stage || null;
      insertData.roadmap = token.roadmap || [];
      insertData.vesting_config = token.vestingConfig || null;
      insertData.graduation_threshold = token.graduationThreshold || null;
    }

    // Insert or update - use type assertion for untyped Supabase client
    const { error } = await (this.supabase
      .from('tokens') as ReturnType<typeof this.supabase.from>)
      .upsert(insertData as never, { onConflict: 'address' });

    if (error) {
      throw new Error(`Failed to save token: ${(error as { message: string }).message}`);
    }
  }

  /**
   * Handle consumer errors
   */
  private handleConsumerError(error: Error): void {
    console.error('[TokenProcessorService] Kinesis consumer error:', error);
  }

  /**
   * Log periodic stats
   */
  private logStats(): void {
    const uptimeMs = Date.now() - this.stats.startTime;
    const uptimeMin = Math.floor(uptimeMs / 60000);

    console.log(
      `[TokenProcessorService] Stats | Uptime: ${uptimeMin}m | ` +
      `Records: ${this.stats.recordsReceived} | ` +
      `Parsed: ${this.stats.tokensParsed} | ` +
      `Processed: ${this.stats.tokensProcessed} | ` +
      `Errors: ${this.stats.parseErrors + this.stats.processErrors}`
    );
  }

  /**
   * Stop the service
   */
  async stop(): Promise<void> {
    console.log('[TokenProcessorService] Stopping...');

    // Stop stats logging
    if (this.statsInterval) {
      clearInterval(this.statsInterval);
      this.statsInterval = null;
    }

    // Stop consumer
    this.consumer.stop();

    // Flush any pending Ably messages
    try {
      await flushAllBatches();
      console.log('[TokenProcessorService] Ably batches flushed');
    } catch (error) {
      console.error('[TokenProcessorService] Error flushing Ably batches:', error);
    }

    // Flush CloudWatch metrics
    await flushMetrics();

    // Close health server
    if (this.healthServer) {
      this.healthServer.close();
      this.healthServer = null;
    }

    this.isRunning = false;

    console.log('[TokenProcessorService] Stopped');
  }

  /**
   * Get current stats
   */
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
  console.log('[TokenProcessor] Starting with zero-downtime deployment support...');

  // Initialize config and Redis early (needed for leader election)
  const config = loadConfig();
  const redis = createRedisClient({
    url: config.redis.url,
    token: config.redis.token,
  });

  // Initialize leader election
  const leaderElection = new LeaderElection({
    serviceName: 'token-processor',
    redis,
    lockTtlSeconds: 30,
    heartbeatIntervalMs: 10000,
    maxWaitMs: 300000,
    onLeadershipLost: () => {
      console.error('[TokenProcessor] CRITICAL: Lost leadership unexpectedly!');
      process.exit(1);
    },
  });

  // Wait for leadership before starting
  console.log('[TokenProcessor] Waiting for leadership...');
  const acquired = await leaderElection.waitForLeadership();

  if (!acquired) {
    console.error('[TokenProcessor] Failed to acquire leadership within timeout. Exiting...');
    process.exit(1);
  }

  console.log('[TokenProcessor] Leadership acquired! Starting service...');

  // Now create and start the service
  const service = new TokenProcessorService();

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
    console.log('[TokenProcessor] Service started successfully with leader election');
  } catch (error) {
    console.error('Failed to start Token Processor Service:', error);
    await leaderElection.releaseLock();
    process.exit(1);
  }
}

main();
