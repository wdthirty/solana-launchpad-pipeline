/**
 * Balance Aggregator Service
 *
 * EC2 service that:
 * 1. Listens to Ably presence on `balance:presence` for active users
 * 2. Subscribes to Helius WebSocket for SOL + platform token balances
 * 3. Publishes balance updates to `user:{userId}:balance` channels
 *
 * Architecture:
 * Ably Presence -> User Tracking -> Helius WS Subscriptions -> Ably Publish
 */

import { createServer, IncomingMessage, ServerResponse } from 'http';
import { createClient, SupabaseClient } from '@supabase/supabase-js';
import * as Ably from 'ably';
import { Connection, PublicKey } from '@solana/web3.js';
import {
  HeliusWebSocketPool,
  parseSolBalance,
  parseTokenBalance,
  AccountUpdate,
} from './lib/helius-ws-pool.js';
import { getAssociatedTokenAddress } from './lib/ata.js';
import type {
  PlatformToken,
  ActiveUser,
  BalanceUpdate,
  TokenBalance,
  PresenceMember,
  TokenAcquiredEvent,
  ServiceStats,
} from './lib/types.js';

// Configuration
const PLATFORM_TOKEN_REFRESH_MS = 5 * 60 * 1000; // 5 minutes
const CONNECTION_CLEANUP_MS = 60 * 1000; // 1 minute
const STATS_LOG_MS = 60 * 1000; // 1 minute
const RESCAN_TOKENS_MS = 60 * 1000; // 1 minute - check for new token acquisitions
const RESCAN_BATCH_DELAY_MS = 100; // 100ms delay between users during rescan to avoid RPC burst

// Ably channel names
const PRESENCE_CHANNEL = 'balance:presence';
const TOKEN_ACQUIRED_CHANNEL = 'balance:token-acquired';

class BalanceAggregatorService {
  private supabase: SupabaseClient;
  private ablyClient: Ably.Realtime | null = null;
  private wsPool: HeliusWebSocketPool;
  private solanaConnection: Connection;

  // State
  private activeUsers: Map<string, ActiveUser> = new Map(); // odId -> ActiveUser
  private platformTokens: Map<string, PlatformToken> = new Map(); // mint -> token info

  // Health & metrics
  private isRunning = false;
  private healthServer: ReturnType<typeof createServer> | null = null;
  private readonly healthPort = parseInt(process.env.HEALTH_PORT || '3005');
  private stats: ServiceStats;

  // Intervals
  private tokenRefreshInterval: NodeJS.Timeout | null = null;
  private cleanupInterval: NodeJS.Timeout | null = null;
  private statsInterval: NodeJS.Timeout | null = null;
  private rescanInterval: NodeJS.Timeout | null = null;

  constructor() {
    // Validate required env vars
    const requiredEnvVars = [
      'ABLY_API_KEY',
      'SUPABASE_URL',
      'SUPABASE_SERVICE_ROLE_KEY',
      'HELIUS_API_KEY',
    ];

    for (const envVar of requiredEnvVars) {
      if (!process.env[envVar]) {
        throw new Error(`Missing required environment variable: ${envVar}`);
      }
    }

    // Initialize Supabase
    this.supabase = createClient(
      process.env.SUPABASE_URL!,
      process.env.SUPABASE_SERVICE_ROLE_KEY!,
      {
        auth: {
          autoRefreshToken: false,
          persistSession: false,
        },
      }
    );

    // Initialize Helius WebSocket pool
    const heliusApiKey = process.env.HELIUS_API_KEY!;
    const wsEndpoint = `wss://mainnet.helius-rpc.com/?api-key=${heliusApiKey}`;

    this.wsPool = new HeliusWebSocketPool({
      wsEndpoint,
      onError: (error) => {
        console.error('[BalanceAggregator] WebSocket pool error:', error.message);
        this.stats.errors++;
      },
    });

    // Initialize Solana RPC connection (for fetching token accounts)
    const rpcEndpoint = `https://mainnet.helius-rpc.com/?api-key=${heliusApiKey}`;
    this.solanaConnection = new Connection(rpcEndpoint, 'confirmed');

    // Initialize stats
    this.stats = {
      activeUsers: 0,
      totalSubscriptions: 0,
      platformTokens: 0,
      solUpdatesReceived: 0,
      tokenUpdatesReceived: 0,
      balancePublishes: 0,
      errors: 0,
      startTime: Date.now(),
    };
  }

  /**
   * Start the service
   */
  async start(): Promise<void> {
    if (this.isRunning) {
      throw new Error('Service is already running');
    }

    console.log('[BalanceAggregator] Starting...');

    // Start health server first
    await this.startHealthServer();

    // Load platform tokens from database
    await this.loadPlatformTokens();

    // Initialize Ably client
    this.ablyClient = new Ably.Realtime({
      key: process.env.ABLY_API_KEY!,
      clientId: 'balance-aggregator-service',
    });

    // Wait for Ably connection
    await new Promise<void>((resolve, reject) => {
      this.ablyClient!.connection.on('connected', () => {
        console.log('[BalanceAggregator] Ably connected');
        resolve();
      });
      this.ablyClient!.connection.on('failed', (err) => {
        reject(new Error(`Ably connection failed: ${err?.reason?.message || 'unknown'}`));
      });
    });

    // Set up presence listener
    await this.setupPresenceListener();

    // Set up token acquisition listener
    await this.setupTokenAcquisitionListener();

    // Sync existing presence members (in case service restarted)
    await this.syncExistingPresence();

    // Start periodic tasks
    this.tokenRefreshInterval = setInterval(
      () => this.loadPlatformTokens(),
      PLATFORM_TOKEN_REFRESH_MS
    );

    this.cleanupInterval = setInterval(
      () => this.wsPool.cleanupEmptyConnections(),
      CONNECTION_CLEANUP_MS
    );

    this.statsInterval = setInterval(
      () => this.logStats(),
      STATS_LOG_MS
    );

    this.rescanInterval = setInterval(
      () => this.rescanAllUsersForNewTokens(),
      RESCAN_TOKENS_MS
    );

    this.isRunning = true;
    console.log('[BalanceAggregator] Started successfully');
  }

  /**
   * Load platform tokens from Supabase
   */
  private async loadPlatformTokens(): Promise<void> {
    try {
      // Supabase has a default limit of 1000 rows, so we need to paginate
      const allTokens: Array<{ address: string; symbol: string; name: string; decimals: number }> = [];
      const pageSize = 1000;
      let offset = 0;
      let hasMore = true;

      while (hasMore) {
        const { data: tokens, error } = await this.supabase
          .from('tokens')
          .select('address, symbol, name, decimals')
          .eq('is_active', true)
          .range(offset, offset + pageSize - 1);

        if (error) {
          console.error('[BalanceAggregator] Error loading platform tokens:', error.message);
          this.stats.errors++;
          return;
        }

        if (tokens && tokens.length > 0) {
          allTokens.push(...tokens);
          offset += pageSize;
          hasMore = tokens.length === pageSize;
        } else {
          hasMore = false;
        }
      }

      this.platformTokens.clear();
      for (const token of allTokens) {
        this.platformTokens.set(token.address, {
          address: token.address,
          symbol: token.symbol || 'UNKNOWN',
          name: token.name || 'Unknown Token',
          decimals: token.decimals || 6,
        });
      }

      this.stats.platformTokens = this.platformTokens.size;
      console.log(`[BalanceAggregator] Loaded ${this.platformTokens.size} platform tokens`);
    } catch (error) {
      console.error('[BalanceAggregator] Error loading platform tokens:', error);
      this.stats.errors++;
    }
  }

  /**
   * Set up Ably presence listener
   */
  private async setupPresenceListener(): Promise<void> {
    const presenceChannel = this.ablyClient!.channels.get(PRESENCE_CHANNEL);

    // Explicitly attach the channel and wait for it
    await presenceChannel.attach();

    presenceChannel.presence.subscribe('enter', async (member) => {
      const data = member.data as PresenceMember;
      if (data?.wallet && data?.userId) {
        console.log(`[BalanceAggregator] User entered: ${data.userId} (${data.wallet.slice(0, 8)}...)`);
        await this.handlePresenceEnter(data);
      }
    });

    presenceChannel.presence.subscribe('leave', async (member) => {
      const data = member.data as PresenceMember;
      if (data?.userId) {
        console.log(`[BalanceAggregator] User left: ${data.userId}`);
        await this.handlePresenceLeave(data);
      }
    });

    console.log('[BalanceAggregator] Presence listener set up');
  }

  /**
   * Set up token acquisition listener
   * When swap-processor detects a user acquired a new platform token
   */
  private async setupTokenAcquisitionListener(): Promise<void> {
    const channel = this.ablyClient!.channels.get(TOKEN_ACQUIRED_CHANNEL);

    channel.subscribe('acquired', async (message) => {
      const event = message.data as TokenAcquiredEvent;
      if (event?.userId && event?.mint) {
        await this.handleTokenAcquired(event);
      }
    });

    console.log('[BalanceAggregator] Token acquisition listener set up');
  }

  /**
   * Sync existing presence members on startup
   */
  private async syncExistingPresence(): Promise<void> {
    try {
      const presenceChannel = this.ablyClient!.channels.get(PRESENCE_CHANNEL);
      const members = await presenceChannel.presence.get();

      if (members.length > 0) {
        console.log(`[BalanceAggregator] Syncing ${members.length} existing presence members`);
      }

      for (const member of members) {
        const data = member.data as PresenceMember;
        if (data?.wallet && data?.userId) {
          await this.handlePresenceEnter(data);
        }
      }
    } catch (error) {
      console.error('[BalanceAggregator] Error syncing existing presence:', error);
      this.stats.errors++;
    }
  }

  /**
   * Handle user entering presence
   */
  private async handlePresenceEnter(member: PresenceMember): Promise<void> {
    const { wallet, userId } = member;

    // Skip if already tracking
    if (this.activeUsers.has(userId)) {
      console.log(`[BalanceAggregator] User ${userId} already tracked, skipping`);
      return;
    }

    const user: ActiveUser = {
      userId,
      wallet,
      solSubscriptionId: null,
      solConnectionIndex: -1,
      solBalance: 0,
      tokenSubscriptions: new Map(),
      tokenBalances: new Map(),
    };

    this.activeUsers.set(userId, user);
    this.stats.activeUsers = this.activeUsers.size;

    try {
      // 1. Subscribe to SOL balance
      await this.subscribeToSolBalance(user);

      // 2. Fetch & subscribe to platform token balances
      await this.subscribeToTokenBalances(user);

      // 3. Publish initial state
      await this.publishFullBalance(user);

      console.log(`[BalanceAggregator] User ${userId} fully subscribed (SOL + ${user.tokenSubscriptions.size} tokens)`);
    } catch (error) {
      console.error(`[BalanceAggregator] Error setting up user ${userId}:`, error);
      this.stats.errors++;
      // Clean up on error
      await this.handlePresenceLeave(member);
    }
  }

  /**
   * Handle user leaving presence
   */
  private async handlePresenceLeave(member: PresenceMember): Promise<void> {
    const { userId } = member;
    const user = this.activeUsers.get(userId);

    if (!user) return;

    // Unsubscribe from SOL
    if (user.solSubscriptionId !== null && user.solConnectionIndex >= 0) {
      try {
        await this.wsPool.unsubscribe(user.solConnectionIndex, user.solSubscriptionId);
      } catch (error) {
        console.error(`[BalanceAggregator] Error unsubscribing SOL for ${userId}:`, error);
      }
    }

    // Unsubscribe from all token accounts
    for (const [mint, sub] of user.tokenSubscriptions) {
      if (sub.subscriptionId !== null) {
        try {
          await this.wsPool.unsubscribe(sub.connectionIndex, sub.subscriptionId);
        } catch (error) {
          console.error(`[BalanceAggregator] Error unsubscribing token ${mint} for ${userId}:`, error);
        }
      }
    }

    this.activeUsers.delete(userId);
    this.stats.activeUsers = this.activeUsers.size;
  }

  /**
   * Subscribe to user's SOL balance
   */
  private async subscribeToSolBalance(user: ActiveUser): Promise<void> {
    // Fetch initial balance via RPC
    try {
      const balance = await this.solanaConnection.getBalance(new PublicKey(user.wallet));
      user.solBalance = balance / 1e9;
    } catch (error) {
      console.error(`[BalanceAggregator] Error fetching initial SOL balance:`, error);
      user.solBalance = 0;
    }

    // Subscribe for updates
    const { connectionIndex, subscriptionId } = await this.wsPool.subscribe(
      user.wallet,
      (update: AccountUpdate) => {
        const newBalance = parseSolBalance(update);
        if (newBalance !== user.solBalance) {
          user.solBalance = newBalance;
          this.stats.solUpdatesReceived++;
          this.publishFullBalance(user);
        }
      }
    );

    user.solSubscriptionId = subscriptionId;
    user.solConnectionIndex = connectionIndex;
  }

  /**
   * Subscribe to user's platform token balances
   * Returns the number of new tokens subscribed
   */
  private async subscribeToTokenBalances(user: ActiveUser): Promise<number> {
    let newTokensSubscribed = 0;

    try {
      // Fetch all token accounts for this wallet
      const tokenAccounts = await this.solanaConnection.getParsedTokenAccountsByOwner(
        new PublicKey(user.wallet),
        { programId: new PublicKey('TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA') }
      );

      // Filter to platform tokens only
      for (const { pubkey, account } of tokenAccounts.value) {
        const parsed = account.data.parsed;
        if (!parsed?.info?.mint) continue;

        const mint = parsed.info.mint;

        // Skip if not a platform token
        if (!this.platformTokens.has(mint)) continue;

        // Skip if already subscribed
        if (user.tokenSubscriptions.has(mint)) continue;

        const tokenAccount = pubkey.toBase58();
        const uiAmount = parsed.info.tokenAmount?.uiAmount || 0;

        await this.subscribeToTokenAccount(user, {
          mint,
          amount: uiAmount,
          tokenAccount,
        });
        newTokensSubscribed++;
      }
    } catch (error) {
      console.error(`[BalanceAggregator] Error fetching token accounts for ${user.userId}:`, error);
      this.stats.errors++;
    }

    return newTokensSubscribed;
  }

  /**
   * Subscribe to a specific token account
   */
  private async subscribeToTokenAccount(
    user: ActiveUser,
    account: { mint: string; amount: number; tokenAccount: string }
  ): Promise<void> {
    const { mint, amount, tokenAccount } = account;

    // Set initial balance
    user.tokenBalances.set(mint, amount);

    try {
      // Subscribe to ATA for updates
      const { connectionIndex, subscriptionId } = await this.wsPool.subscribe(
        tokenAccount,
        (update: AccountUpdate) => {
          const newBalance = parseTokenBalance(update);
          const oldBalance = user.tokenBalances.get(mint) || 0;
          if (newBalance !== oldBalance) {
            user.tokenBalances.set(mint, newBalance);
            this.stats.tokenUpdatesReceived++;
            this.publishFullBalance(user);
          }
        }
      );

      user.tokenSubscriptions.set(mint, {
        tokenAccount,
        mint,
        subscriptionId,
        connectionIndex,
      });
    } catch (error) {
      console.error(`[BalanceAggregator] Error subscribing to token ${mint}:`, error);
      this.stats.errors++;
    }
  }

  /**
   * Handle notification that a user acquired a new token
   */
  private async handleTokenAcquired(event: TokenAcquiredEvent): Promise<void> {
    const { userId, wallet, mint } = event;

    const user = this.activeUsers.get(userId);
    if (!user) return;

    // Skip if not a platform token
    if (!this.platformTokens.has(mint)) return;

    // Skip if already subscribed
    if (user.tokenSubscriptions.has(mint)) return;

    console.log(`[BalanceAggregator] User ${userId} acquired new token ${mint}`);

    // Derive ATA
    const tokenAccount = getAssociatedTokenAddress(wallet, mint);

    // Fetch current balance
    let balance = 0;
    try {
      const accountInfo = await this.solanaConnection.getParsedAccountInfo(new PublicKey(tokenAccount));
      if (accountInfo.value) {
        const parsed = (accountInfo.value.data as { parsed?: { info?: { tokenAmount?: { uiAmount: number } } } }).parsed;
        balance = parsed?.info?.tokenAmount?.uiAmount || 0;
      }
    } catch (error) {
      console.error(`[BalanceAggregator] Error fetching balance for new token:`, error);
    }

    await this.subscribeToTokenAccount(user, { mint, amount: balance, tokenAccount });
    await this.publishFullBalance(user);
  }

  /**
   * Periodically rescan all users for new token acquisitions
   * This catches tokens acquired outside our swap processor
   *
   * Simple approach: just add delay between users to avoid RPC burst
   */
  private async rescanAllUsersForNewTokens(): Promise<void> {
    const users = Array.from(this.activeUsers.values());

    for (let i = 0; i < users.length; i++) {
      const user = users[i];

      try {
        const newTokens = await this.subscribeToTokenBalances(user);

        // If we found new tokens, publish updated balance
        if (newTokens > 0) {
          await this.publishFullBalance(user);
        }
      } catch (error) {
        console.error(`[BalanceAggregator] Error rescanning user ${user.userId}:`, error);
      }

      // Small delay between users to avoid RPC burst (skip delay for last user)
      if (i < users.length - 1) {
        await new Promise(resolve => setTimeout(resolve, RESCAN_BATCH_DELAY_MS));
      }
    }
  }

  /**
   * Publish full balance state to user's channel
   */
  private async publishFullBalance(user: ActiveUser): Promise<void> {
    if (!this.ablyClient) return;

    const tokens: TokenBalance[] = [];

    for (const [mint, amount] of user.tokenBalances) {
      const token = this.platformTokens.get(mint);
      if (token) {
        tokens.push({
          mint,
          symbol: token.symbol,
          name: token.name,
          amount,
          decimals: token.decimals,
        });
      }
    }

    const update: BalanceUpdate = {
      wallet: user.wallet,
      sol: user.solBalance,
      tokens,
      timestamp: Date.now(),
    };

    try {
      const channel = this.ablyClient.channels.get(`user:${user.userId}:balance`);
      await channel.publish('update', update);
      this.stats.balancePublishes++;
    } catch (error) {
      console.error(`[BalanceAggregator] Error publishing balance for ${user.userId}:`, error);
      this.stats.errors++;
    }
  }

  /**
   * Start health server
   */
  private startHealthServer(): Promise<void> {
    return new Promise((resolve) => {
      this.healthServer = createServer((req: IncomingMessage, res: ServerResponse) => {
        if (req.url === '/health' || req.url === '/') {
          const wsMetrics = this.wsPool.getMetrics();
          const status = {
            status: this.isRunning ? 'healthy' : 'starting',
            uptime: Date.now() - this.stats.startTime,
            stats: this.stats,
            wsPool: wsMetrics,
          };
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(JSON.stringify(status, null, 2));
        } else if (req.url === '/metrics') {
          const wsMetrics = this.wsPool.getMetrics();
          const metrics = [
            `balance_aggregator_active_users ${this.stats.activeUsers}`,
            `balance_aggregator_total_subscriptions ${wsMetrics.totalSubscriptions}`,
            `balance_aggregator_platform_tokens ${this.stats.platformTokens}`,
            `balance_aggregator_sol_updates ${this.stats.solUpdatesReceived}`,
            `balance_aggregator_token_updates ${this.stats.tokenUpdatesReceived}`,
            `balance_aggregator_balance_publishes ${this.stats.balancePublishes}`,
            `balance_aggregator_errors ${this.stats.errors}`,
            `balance_aggregator_ws_connections ${wsMetrics.totalConnections}`,
          ].join('\n');
          res.writeHead(200, { 'Content-Type': 'text/plain' });
          res.end(metrics);
        } else {
          res.writeHead(404);
          res.end('Not Found');
        }
      });

      this.healthServer.listen(this.healthPort, () => {
        console.log(`[BalanceAggregator] Health server listening on port ${this.healthPort}`);
        resolve();
      });
    });
  }

  /**
   * Log periodic stats
   */
  private logStats(): void {
    const uptimeMs = Date.now() - this.stats.startTime;
    const uptimeMin = Math.floor(uptimeMs / 60000);
    const wsMetrics = this.wsPool.getMetrics();

    console.log(
      `[BalanceAggregator] Stats | Uptime: ${uptimeMin}m | ` +
      `Users: ${this.stats.activeUsers} | ` +
      `Subscriptions: ${wsMetrics.totalSubscriptions} | ` +
      `WS Connections: ${wsMetrics.activeConnections}/${wsMetrics.totalConnections} | ` +
      `SOL updates: ${this.stats.solUpdatesReceived} | ` +
      `Token updates: ${this.stats.tokenUpdatesReceived} | ` +
      `Publishes: ${this.stats.balancePublishes} | ` +
      `Errors: ${this.stats.errors}`
    );
  }

  /**
   * Stop the service
   */
  async stop(): Promise<void> {
    console.log('[BalanceAggregator] Stopping...');

    // Clear intervals
    if (this.tokenRefreshInterval) clearInterval(this.tokenRefreshInterval);
    if (this.cleanupInterval) clearInterval(this.cleanupInterval);
    if (this.statsInterval) clearInterval(this.statsInterval);
    if (this.rescanInterval) clearInterval(this.rescanInterval);

    // Shutdown WebSocket pool
    await this.wsPool.shutdown();

    // Close Ably
    if (this.ablyClient) {
      this.ablyClient.close();
      this.ablyClient = null;
    }

    // Close health server
    if (this.healthServer) {
      this.healthServer.close();
      this.healthServer = null;
    }

    this.isRunning = false;
    console.log('[BalanceAggregator] Stopped');
  }
}

/**
 * Main entry point
 */
async function main(): Promise<void> {
  const service = new BalanceAggregatorService();

  // Graceful shutdown handlers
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
    console.error('Failed to start Balance Aggregator Service:', error);
    process.exit(1);
  }
}

main();
