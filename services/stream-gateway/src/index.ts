/**
 * Stream Gateway Service
 *
 * Connects to Helius Laserstream with 6 discriminator-filtered subscriptions,
 * transforms transactions into a minimal format, and routes to Kinesis streams.
 *
 * Subscriptions:
 * 1. DBC SWAP - Legacy swaps (Jupiter, older integrations)
 * 2. DBC SWAP2 - Newer direct swaps
 * 3. DBC INITIALIZE_POOL_SPL - Token creation
 * 4. DBC MIGRATION_DAMM_V2 - Migrations to DAMM v2
 * 5. DAMM v2 SWAP - Post-migration swaps (legacy instruction)
 * 6. DAMM v2 SWAP2 - Post-migration swaps (newer instruction)
 *
 * Output Format:
 * {
 *   slot: number,
 *   signature: string (base58),
 *   success: boolean,
 *   quoteToken?: "SOL" | "USDC" (swaps only),
 *   accountKeys: string[] (merged static + ALT addresses, base58),
 *   instructions: [{ programIndex, accountIndexes, data }],
 *   innerInstructions: [{ index, instructions: [{ programIndex, data }] }],
 *   logMessages?: string[] (token creation only)
 * }
 */

import {
  subscribe,
  CommitmentLevel,
  type LaserstreamConfig as HeliusLaserstreamConfig,
  type SubscribeUpdate,
  type StreamHandle,
  type ChannelOptions,
} from 'helius-laserstream';
import { Redis } from '@upstash/redis';
import {
  INSTRUCTION_DISCRIMINATORS,
  METEORA_DBC_PROGRAM_ID,
  METEORA_DAMM_V2_PROGRAM_ID,
  PLATFORM_SIGNER_ADDRESS,
  pubkeyToBase58,
  signatureToBase58,
} from './constants.js';
import { TransactionType } from './classifier.js';
import { KinesisProducer } from './kinesis-producer.js';
import { HealthServer } from './health.js';
import { LeaderElection } from './leader-election.js';
import { GracefulShutdown, setupSignalHandlers, SHUTDOWN_PRIORITIES } from './graceful-shutdown.js';

/**
 * Kinesis output format - exactly what downstream processors expect
 */
interface KinesisTransactionPayload {
  slot: number;
  signature: string;
  success: boolean;
  quoteToken?: 'SOL' | 'USDC' | 'USD1';
  /** Instruction type that triggered this transaction: 'SWAP' (v1) or 'SWAP2' (v2) */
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
      accountIndexes: number[];
      data: string;
    }>;
  }>;
  logMessages?: string[];
}

/**
 * Configuration for Laserstream client
 */
interface LaserstreamClientConfig {
  apiKey: string;
  network: 'mainnet-beta' | 'devnet';
  programAddress: string;
  instructionDiscriminator: readonly number[];
  requiredAccounts?: string[]; // Filter to ONLY transactions involving ALL these accounts (AND logic)
  onTransaction: (update: SubscribeUpdate) => Promise<void>;
  onError: (error: Error) => void;
  onConnect: () => void;
  onDisconnect: () => void;
}

/**
 * Laserstream Client - connects to Helius gRPC stream
 */
class LaserstreamClient {
  private config: LaserstreamClientConfig;
  private stream: StreamHandle | null = null;
  private connected = false;

  constructor(config: LaserstreamClientConfig) {
    this.config = config;
  }

  private getEndpoint(): string {
    return this.config.network === 'devnet'
      ? 'https://laserstream-devnet.helius-rpc.com'
      : 'https://laserstream-mainnet.helius-rpc.com';
  }

  async start(): Promise<void> {
    if (this.connected) {
      console.warn('[Laserstream] Already connected');
      return;
    }

    const endpoint = this.getEndpoint();
    console.log(`[Laserstream] Connecting to ${endpoint} for program ${this.config.programAddress}`);

    const channelOptions: ChannelOptions = {
      'grpc.keepalive_time_ms': 30000,
      'grpc.keepalive_timeout_ms': 10000,
      'grpc.keepalive_permit_without_calls': 1,
      'grpc.http2.max_pings_without_data': 0,
      'grpc.http2.min_time_between_pings_ms': 10000,
      'grpc.http2.min_ping_interval_without_data_ms': 5000,
      'grpc.max_connection_idle_ms': 300000,
      'grpc.max_connection_age_ms': 3600000,
      'grpc.max_receive_message_length': 16 * 1024 * 1024,
      'grpc.max_send_message_length': 16 * 1024 * 1024,
      'grpc.default_compression_algorithm': 2,
      'grpc.default_compression_level': 2,
    };

    const laserstreamConfig: HeliusLaserstreamConfig = {
      apiKey: this.config.apiKey,
      endpoint,
      replay: true,
      channelOptions,
      maxReconnectAttempts: 120,
    };

    const discriminatorBase64 = Buffer.from(this.config.instructionDiscriminator).toString('base64');

    const subscribeRequest = {
      transactions: {
        'meteora-txs': {
          accountInclude: [this.config.programAddress],
          accountExclude: [],
          accountRequired: this.config.requiredAccounts || [],
          vote: false,
          failed: false,
          filters: [
            {
              memcmp: {
                offset: 0,
                bytes: discriminatorBase64,
                dataType: 'base64',
              },
            },
          ],
        },
      },
      commitment: CommitmentLevel.CONFIRMED,
    };

    try {
      this.stream = await subscribe(
        laserstreamConfig,
        subscribeRequest,
        async (update: SubscribeUpdate) => {
          try {
            if (update.transaction) {
              await this.config.onTransaction(update);
            }
          } catch (error) {
            console.error('[Laserstream] Error processing transaction:', error);
            this.config.onError(error as Error);
          }
        },
        async (error: Error) => {
          console.error('[Laserstream] Stream error:', error);
          this.connected = false;
          this.config.onError(error);
          this.config.onDisconnect();
        }
      );

      this.connected = true;
      console.log(`[Laserstream] Connected to ${this.config.programAddress}`);
      this.config.onConnect();
    } catch (error) {
      console.error('[Laserstream] Connection error:', error);
      this.connected = false;
      this.config.onError(error as Error);
      throw error;
    }
  }

  stop(): void {
    if (!this.connected) return;
    if (this.stream) {
      this.stream.cancel();
      this.stream = null;
    }
    this.connected = false;
    this.config.onDisconnect();
  }

  isConnected(): boolean {
    return this.connected;
  }
}

/**
 * Stream Gateway Configuration
 */
interface StreamGatewayConfig {
  heliusApiKey: string;
  network: 'mainnet-beta' | 'devnet';
  healthPort: number;
  enableLogging: boolean;
}

/**
 * Stream Gateway Service
 */
export class StreamGateway {
  private config: StreamGatewayConfig;
  private producer: KinesisProducer;
  private healthServer: HealthServer;
  private streams: Map<string, LaserstreamClient> = new Map();
  private isRunning = false;

  private stats = {
    transactionsReceived: 0,
    tokenCreations: 0,
    swaps: 0,
    migrations: 0,
    errors: 0,
    reconnects: 0,
    lastActivity: Date.now(),
  };

  constructor(config: StreamGatewayConfig) {
    this.config = config;
    this.producer = new KinesisProducer();
    this.healthServer = new HealthServer(config.healthPort);
  }

  async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Stream Gateway is already running');
    }

    this.log('Starting Stream Gateway...');
    this.log(`Network: ${this.config.network}`);
    this.log(`DBC Program: ${METEORA_DBC_PROGRAM_ID.toBase58()}`);
    this.log(`DAMM v2 Program: ${METEORA_DAMM_V2_PROGRAM_ID.toBase58()}`);
    this.log(`Token creation filter: ENABLED - platform signer: ${PLATFORM_SIGNER_ADDRESS}`);

    await this.healthServer.start();
    await this.initializeStreams();

    const streamNames = Array.from(this.streams.keys());
    await Promise.all(
      streamNames.map(name => this.streams.get(name)!.start())
    );

    this.isRunning = true;
    this.healthServer.setLaserstreamConnected(true);
    this.log('Stream Gateway started successfully');

    setInterval(() => this.logStats(), 60000);
  }

  /**
   * Initialize 6 Laserstream connections
   */
  private async initializeStreams(): Promise<void> {
    // Stream 1: DBC SWAP (legacy - Jupiter, older integrations)
    this.streams.set('dbc-swap', new LaserstreamClient({
      apiKey: this.config.heliusApiKey,
      network: this.config.network,
      programAddress: METEORA_DBC_PROGRAM_ID.toBase58(),
      instructionDiscriminator: INSTRUCTION_DISCRIMINATORS.SWAP,
      onTransaction: (update) => this.handleTransaction(update, 'DBC', 'SWAP', 'SWAP'),
      onError: (error) => this.handleStreamError('dbc-swap', error),
      onConnect: () => this.handleStreamConnect('dbc-swap'),
      onDisconnect: () => this.handleStreamDisconnect('dbc-swap'),
    }));

    // Stream 2: DBC SWAP2 (newer direct swaps)
    this.streams.set('dbc-swap2', new LaserstreamClient({
      apiKey: this.config.heliusApiKey,
      network: this.config.network,
      programAddress: METEORA_DBC_PROGRAM_ID.toBase58(),
      instructionDiscriminator: INSTRUCTION_DISCRIMINATORS.SWAP2,
      onTransaction: (update) => this.handleTransaction(update, 'DBC', 'SWAP', 'SWAP2'),
      onError: (error) => this.handleStreamError('dbc-swap2', error),
      onConnect: () => this.handleStreamConnect('dbc-swap2'),
      onDisconnect: () => this.handleStreamDisconnect('dbc-swap2'),
    }));

    // Stream 3: DBC Token Creation - Only tokens created via our platform signer
    this.streams.set('dbc-token-creation', new LaserstreamClient({
      apiKey: this.config.heliusApiKey,
      network: this.config.network,
      programAddress: METEORA_DBC_PROGRAM_ID.toBase58(),
      instructionDiscriminator: INSTRUCTION_DISCRIMINATORS.INITIALIZE_POOL_SPL,
      requiredAccounts: [PLATFORM_SIGNER_ADDRESS], // Filter to only platform tokens
      onTransaction: (update) => this.handleTransaction(update, 'DBC', 'TOKEN_CREATION'),
      onError: (error) => this.handleStreamError('dbc-token-creation', error),
      onConnect: () => this.handleStreamConnect('dbc-token-creation'),
      onDisconnect: () => this.handleStreamDisconnect('dbc-token-creation'),
    }));

    // Stream 4: DBC Migration
    this.streams.set('dbc-migration', new LaserstreamClient({
      apiKey: this.config.heliusApiKey,
      network: this.config.network,
      programAddress: METEORA_DBC_PROGRAM_ID.toBase58(),
      instructionDiscriminator: INSTRUCTION_DISCRIMINATORS.MIGRATION_DAMM_V2,
      onTransaction: (update) => this.handleTransaction(update, 'DBC', 'MIGRATION'),
      onError: (error) => this.handleStreamError('dbc-migration', error),
      onConnect: () => this.handleStreamConnect('dbc-migration'),
      onDisconnect: () => this.handleStreamDisconnect('dbc-migration'),
    }));

    // Stream 5: DAMM v2 SWAP (legacy - post-migration swaps via older instruction)
    this.streams.set('dammv2-swap', new LaserstreamClient({
      apiKey: this.config.heliusApiKey,
      network: this.config.network,
      programAddress: METEORA_DAMM_V2_PROGRAM_ID.toBase58(),
      instructionDiscriminator: INSTRUCTION_DISCRIMINATORS.SWAP,
      onTransaction: (update) => this.handleTransaction(update, 'DAMM_V2', 'SWAP', 'SWAP'),
      onError: (error) => this.handleStreamError('dammv2-swap', error),
      onConnect: () => this.handleStreamConnect('dammv2-swap'),
      onDisconnect: () => this.handleStreamDisconnect('dammv2-swap'),
    }));

    // Stream 6: DAMM v2 SWAP2 (newer - post-migration swaps via newer instruction)
    this.streams.set('dammv2-swap2', new LaserstreamClient({
      apiKey: this.config.heliusApiKey,
      network: this.config.network,
      programAddress: METEORA_DAMM_V2_PROGRAM_ID.toBase58(),
      instructionDiscriminator: INSTRUCTION_DISCRIMINATORS.SWAP2,
      onTransaction: (update) => this.handleTransaction(update, 'DAMM_V2', 'SWAP', 'SWAP2'),
      onError: (error) => this.handleStreamError('dammv2-swap2', error),
      onConnect: () => this.handleStreamConnect('dammv2-swap2'),
      onDisconnect: () => this.handleStreamDisconnect('dammv2-swap2'),
    }));

    this.log(`Initialized ${this.streams.size} Laserstream connections`);
  }

  /**
   * Convert binary data to base64 string
   */
  private toBase64(data: unknown): string {
    if (data === null || data === undefined) return '';
    try {
      if (Buffer.isBuffer(data)) {
        return data.toString('base64');
      }
      if (data instanceof Uint8Array) {
        return Buffer.from(data).toString('base64');
      }
      if (typeof data === 'object' && 'length' in data && typeof (data as ArrayLike<number>).length === 'number') {
        const arr = data as ArrayLike<number>;
        if (arr.length === 0) return '';
        const bytes = Array.from({ length: arr.length }, (_, i) => arr[i]);
        return Buffer.from(bytes).toString('base64');
      }
      if (Array.isArray(data)) {
        return Buffer.from(data as number[]).toString('base64');
      }
      return '';
    } catch {
      return '';
    }
  }

  /**
   * Convert binary public key to base58
   */
  private toBase58Pubkey(data: unknown): string {
    if (data === null || data === undefined) return '';
    try {
      let bytes: Uint8Array;
      if (data instanceof Uint8Array) {
        bytes = data;
      } else if (Buffer.isBuffer(data)) {
        bytes = new Uint8Array(data);
      } else if (typeof data === 'object' && 'length' in data) {
        const arr = data as ArrayLike<number>;
        bytes = new Uint8Array(Array.from({ length: arr.length }, (_, i) => arr[i]));
      } else if (Array.isArray(data)) {
        bytes = new Uint8Array(data);
      } else {
        return '';
      }
      return pubkeyToBase58(bytes);
    } catch {
      return '';
    }
  }

  /**
   * Convert binary signature to base58
   */
  private toBase58Signature(data: unknown): string {
    if (data === null || data === undefined) return '';
    try {
      let bytes: Uint8Array;
      if (data instanceof Uint8Array) {
        bytes = data;
      } else if (Buffer.isBuffer(data)) {
        bytes = new Uint8Array(data);
      } else if (typeof data === 'object' && 'length' in data) {
        const arr = data as ArrayLike<number>;
        bytes = new Uint8Array(Array.from({ length: arr.length }, (_, i) => arr[i]));
      } else if (Array.isArray(data)) {
        bytes = new Uint8Array(data);
      } else {
        return '';
      }
      return signatureToBase58(bytes);
    } catch {
      return '';
    }
  }

  // NOTE: All platform pools use SOL as quote token.
  // USDC detection was removed because multi-hop swaps (e.g., SOL→USDC→TOKEN)
  // would incorrectly detect USDC from postTokenBalances, causing ~7x price errors.

  /**
   * Transform transaction to Kinesis output format
   */
  private packageTransaction(
    update: SubscribeUpdate,
    txType: TransactionType,
    instructionType?: 'SWAP' | 'SWAP2'
  ): KinesisTransactionPayload | null {
    try {
      const tx = update.transaction;
      if (!tx) return null;

      const innerTx = tx.transaction?.transaction;
      const meta = tx.transaction?.meta;
      const message = innerTx?.message;

      // Extract signature (base58)
      let signature = '';
      const sigs = innerTx?.signatures;
      if (sigs && sigs.length > 0 && sigs[0]) {
        signature = this.toBase58Signature(sigs[0]);
      }

      // Determine success
      const success = meta?.err === null || meta?.err === undefined;

      // Merge account keys: static + loadedWritable + loadedReadonly
      const accountKeys: string[] = [];

      // Static account keys from message
      const staticKeys = message?.accountKeys || [];
      for (const key of staticKeys) {
        accountKeys.push(this.toBase58Pubkey(key));
      }

      // Loaded writable addresses from ALT resolution
      const loadedWritable = meta?.loadedWritableAddresses || [];
      for (const addr of loadedWritable) {
        accountKeys.push(this.toBase58Pubkey(addr));
      }

      // Loaded readonly addresses from ALT resolution
      const loadedReadonly = meta?.loadedReadonlyAddresses || [];
      for (const addr of loadedReadonly) {
        accountKeys.push(this.toBase58Pubkey(addr));
      }

      // Transform instructions
      const instructions: KinesisTransactionPayload['instructions'] = [];
      for (const ix of message?.instructions || []) {
        instructions.push({
          programIndex: ix.programIdIndex ?? 0,
          accountIndexes: ix.accounts ? Array.from(ix.accounts) : [],
          data: this.toBase64(ix.data),
        });
      }

      // Transform inner instructions
      const innerInstructions: KinesisTransactionPayload['innerInstructions'] = [];
      for (const innerIx of meta?.innerInstructions || []) {
        const ixs: Array<{ programIndex: number; accountIndexes: number[]; data: string }> = [];
        for (const inner of innerIx.instructions || []) {
          ixs.push({
            programIndex: inner.programIdIndex ?? 0,
            accountIndexes: inner.accounts ? Array.from(inner.accounts) : [],
            data: this.toBase64(inner.data),
          });
        }
        innerInstructions.push({
          index: innerIx.index ?? 0,
          instructions: ixs,
        });
      }

      // Build payload
      const payload: KinesisTransactionPayload = {
        slot: tx.slot ?? 0,
        signature,
        success,
        accountKeys,
        instructions,
        innerInstructions,
      };

      // Add quoteToken and instructionType for swap transactions
      // All platform pools use SOL as quote token (hardcoded)
      if (txType === 'SWAP') {
        payload.quoteToken = 'SOL';
        if (instructionType) {
          payload.instructionType = instructionType;
        }
      }

      // Add logMessages for token creation and migrations
      // Token creation: Parse metadata from logs
      // Migrations: Parse EvtPoolCreated event from CPI logs for deterministic token/pool extraction
      if (txType === 'TOKEN_CREATION' || txType === 'MIGRATION') {
        payload.logMessages = meta?.logMessages || [];
      }

      return payload;
    } catch (error) {
      this.logError('Error packaging transaction', error);
      return null;
    }
  }

  /**
   * Handle incoming transaction
   */
  private async handleTransaction(
    update: SubscribeUpdate,
    program: 'DBC' | 'DAMM_V2',
    txType: TransactionType,
    instructionType?: 'SWAP' | 'SWAP2'
  ): Promise<void> {
    try {
      this.stats.transactionsReceived++;
      this.stats.lastActivity = Date.now();
      this.healthServer.updateHeartbeat();

      const tx = update.transaction;
      if (!tx) return;

      // Package transaction into output format
      const payload = this.packageTransaction(update, txType, instructionType);
      if (!payload) {
        this.logError('Failed to package transaction', null);
        return;
      }

      // Serialize to JSON
      const serializedData = JSON.stringify(payload);

      // Update stats
      switch (txType) {
        case 'TOKEN_CREATION':
          this.stats.tokenCreations++;
          break;
        case 'SWAP':
          this.stats.swaps++;
          break;
        case 'MIGRATION':
          this.stats.migrations++;
          break;
      }

      // Send to Kinesis
      await this.producer.addTransaction({
        type: txType,
        program,
        discriminator: this.getDiscriminatorForType(txType),
        signature: payload.signature,
        slot: payload.slot,
        timestamp: Date.now(),
        data: Buffer.from(serializedData),
      });

      this.healthServer.incrementTransactions();
    } catch (error) {
      this.stats.errors++;
      this.healthServer.recordError();
      this.logError('Error handling transaction', error);
    }
  }

  private getDiscriminatorForType(type: TransactionType): readonly number[] {
    switch (type) {
      case 'TOKEN_CREATION':
        return INSTRUCTION_DISCRIMINATORS.INITIALIZE_POOL_SPL;
      case 'MIGRATION':
        return INSTRUCTION_DISCRIMINATORS.MIGRATION_DAMM_V2;
      case 'SWAP':
      default:
        return INSTRUCTION_DISCRIMINATORS.SWAP2;
    }
  }

  private handleStreamConnect(streamName: string): void {
    this.log(`Stream connected: ${streamName}`);
  }

  private handleStreamDisconnect(streamName: string): void {
    this.log(`Stream disconnected: ${streamName}`);
    this.stats.reconnects++;

    const connectedCount = Array.from(this.streams.values())
      .filter(s => s.isConnected()).length;

    if (connectedCount === 0) {
      this.healthServer.setLaserstreamConnected(false);
    }
  }

  private handleStreamError(streamName: string, error: Error): void {
    this.stats.errors++;
    this.healthServer.recordError();
    this.logError(`Stream error (${streamName})`, error);
  }

  private logStats(): void {
    const producerMetrics = this.producer.getMetrics();
    const bufferSizes = this.producer.getBufferSizes();

    console.log(`[StreamGateway] Stats | Received: ${this.stats.transactionsReceived} | ` +
      `Tokens: ${this.stats.tokenCreations} | Swaps: ${this.stats.swaps} | ` +
      `Migrations: ${this.stats.migrations} | Errors: ${this.stats.errors} | ` +
      `Kinesis Sent: ${producerMetrics.recordsSent} | Failed: ${producerMetrics.recordsFailed}`);

    const nonEmptyBuffers = Object.entries(bufferSizes)
      .filter(([_, size]) => size > 0);
    if (nonEmptyBuffers.length > 0) {
      console.log(`[StreamGateway] Buffers: ${nonEmptyBuffers.map(([k, v]) => `${k}=${v}`).join(', ')}`);
    }
  }

  async stop(): Promise<void> {
    this.log('Stopping Stream Gateway...');

    for (const [name, stream] of this.streams) {
      this.log(`Stopping stream: ${name}`);
      stream.stop();
    }

    await this.producer.shutdown();
    await this.healthServer.stop();

    this.isRunning = false;
    this.log('Stream Gateway stopped');
  }

  getStats() {
    return {
      ...this.stats,
      producer: this.producer.getMetrics(),
      buffers: this.producer.getBufferSizes(),
      health: this.healthServer.getHealthStatus(),
    };
  }

  private log(message: string): void {
    if (this.config.enableLogging) {
      console.log(`[StreamGateway] ${message}`);
    }
  }

  private logError(message: string, error: unknown): void {
    console.error(`[StreamGateway] ${message}:`, error);
  }
}

/**
 * Main entry point with Leader Election for Zero-Downtime Deployments
 */
async function main(): Promise<void> {
  console.log('[StreamGateway] Starting with zero-downtime deployment support...');

  const heliusApiKey = process.env.HELIUS_API_KEY;
  const redisUrl = process.env.UPSTASH_REDIS_REST_URL;
  const redisToken = process.env.UPSTASH_REDIS_REST_TOKEN;

  if (!heliusApiKey) {
    console.error('ERROR: HELIUS_API_KEY environment variable is required');
    process.exit(1);
  }

  if (!redisUrl || !redisToken) {
    console.error('ERROR: UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN are required for leader election');
    process.exit(1);
  }

  // Initialize Redis for leader election
  const redis = new Redis({
    url: redisUrl,
    token: redisToken,
  });

  // Initialize leader election
  const leaderElection = new LeaderElection({
    serviceName: 'stream-gateway',
    redis,
    lockTtlSeconds: 30,
    heartbeatIntervalMs: 10000,
    maxWaitMs: 300000,
    onLeadershipLost: () => {
      console.error('[StreamGateway] CRITICAL: Lost leadership unexpectedly!');
      process.exit(1);
    },
  });

  // Wait for leadership before starting
  console.log('[StreamGateway] Waiting for leadership...');
  const acquired = await leaderElection.waitForLeadership();

  if (!acquired) {
    console.error('[StreamGateway] Failed to acquire leadership within timeout. Exiting...');
    process.exit(1);
  }

  console.log('[StreamGateway] Leadership acquired! Starting service...');

  // Now create and start the gateway
  const gateway = new StreamGateway({
    heliusApiKey,
    network: (process.env.SOLANA_NETWORK as 'mainnet-beta' | 'devnet') || 'mainnet-beta',
    healthPort: parseInt(process.env.HEALTH_PORT || '3000', 10),
    enableLogging: true,
  });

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
    name: 'Stop gateway',
    priority: SHUTDOWN_PRIORITIES.FLUSH_WRITES,
    handler: async () => {
      await gateway.stop();
    },
  });

  // Setup signal handlers
  setupSignalHandlers(gracefulShutdown, true);

  try {
    await gateway.start();
    console.log('[StreamGateway] Service started successfully with leader election');
  } catch (error) {
    console.error('Failed to start Stream Gateway:', error);
    await leaderElection.releaseLock();
    process.exit(1);
  }
}

main();
