/**
 * Helius WebSocket Connection Pool
 *
 * Manages a pool of WebSocket connections to Helius for account subscriptions.
 * Each connection handles up to MAX_SUBSCRIPTIONS_PER_CONNECTION subscriptions.
 *
 * Supports:
 * - SOL balance subscriptions (wallet addresses)
 * - SPL token account subscriptions (ATAs)
 */

import WebSocket from 'ws';

const MAX_SUBSCRIPTIONS_PER_CONNECTION = 40;
const PING_INTERVAL_MS = 30000; // 30 seconds - Helius has 10min timeout
const RECONNECT_DELAY_MS = 5000;
const MAX_RECONNECT_ATTEMPTS = 10;

export interface AccountUpdate {
  lamports?: number;
  data?: {
    parsed?: {
      info?: {
        tokenAmount?: {
          uiAmount: number;
          decimals: number;
          amount: string;
        };
      };
    };
  };
}

export type AccountUpdateCallback = (update: AccountUpdate) => void;

interface Subscription {
  account: string;
  callback: AccountUpdateCallback;
  subscriptionId: number | null;
}

interface HeliusConnection {
  ws: WebSocket | null;
  subscriptions: Map<string, Subscription>; // account -> subscription
  subscriptionIdToAccount: Map<number, string>; // subscriptionId -> account
  isConnecting: boolean;
  isConnected: boolean;
  reconnectAttempts: number;
  pingInterval: NodeJS.Timeout | null;
  requestId: number;
  pendingRequests: Map<number, { resolve: (id: number) => void; reject: (err: Error) => void }>;
}

export class HeliusWebSocketPool {
  private connections: HeliusConnection[] = [];
  private wsEndpoint: string;
  private onError: (error: Error) => void;

  constructor(config: {
    wsEndpoint: string;
    onError?: (error: Error) => void;
  }) {
    this.wsEndpoint = config.wsEndpoint;
    this.onError = config.onError || console.error;
  }

  /**
   * Subscribe to an account for balance updates
   * Returns connection index and subscription ID for later unsubscription
   */
  async subscribe(
    account: string,
    callback: AccountUpdateCallback
  ): Promise<{ connectionIndex: number; subscriptionId: number }> {
    // Find or create a connection with capacity
    const connection = await this.getAvailableConnection();
    const connectionIndex = this.connections.indexOf(connection);

    // Subscribe on this connection
    const subscriptionId = await this.subscribeOnConnection(connection, account, callback);

    return { connectionIndex, subscriptionId };
  }

  /**
   * Unsubscribe from an account
   */
  async unsubscribe(connectionIndex: number, subscriptionId: number): Promise<void> {
    const connection = this.connections[connectionIndex];
    if (!connection) return;

    const account = connection.subscriptionIdToAccount.get(subscriptionId);
    if (!account) return;

    // Send unsubscribe request
    if (connection.ws && connection.isConnected) {
      const requestId = ++connection.requestId;
      connection.ws.send(JSON.stringify({
        jsonrpc: '2.0',
        id: requestId,
        method: 'accountUnsubscribe',
        params: [subscriptionId],
      }));
    }

    // Clean up maps
    connection.subscriptions.delete(account);
    connection.subscriptionIdToAccount.delete(subscriptionId);
  }

  /**
   * Get metrics about the connection pool
   */
  getMetrics(): {
    totalConnections: number;
    activeConnections: number;
    totalSubscriptions: number;
    subscriptionsPerConnection: number[];
  } {
    const activeConnections = this.connections.filter(c => c.isConnected).length;
    const subscriptionsPerConnection = this.connections.map(c => c.subscriptions.size);
    const totalSubscriptions = subscriptionsPerConnection.reduce((a, b) => a + b, 0);

    return {
      totalConnections: this.connections.length,
      activeConnections,
      totalSubscriptions,
      subscriptionsPerConnection,
    };
  }

  /**
   * Gracefully shutdown all connections
   */
  async shutdown(): Promise<void> {
    console.log('[HeliusWSPool] Shutting down...');

    for (const connection of this.connections) {
      if (connection.pingInterval) {
        clearInterval(connection.pingInterval);
      }
      if (connection.ws) {
        connection.ws.close();
      }
    }

    this.connections = [];
    console.log('[HeliusWSPool] Shutdown complete');
  }

  /**
   * Clean up empty connections (keep at least 1)
   */
  cleanupEmptyConnections(): void {
    for (let i = this.connections.length - 1; i > 0; i--) {
      const conn = this.connections[i];
      if (conn.subscriptions.size === 0) {
        if (conn.pingInterval) clearInterval(conn.pingInterval);
        if (conn.ws) conn.ws.close();
        this.connections.splice(i, 1);
        console.log('[HeliusWSPool] Cleaned up empty connection');
      }
    }
  }

  private async getAvailableConnection(): Promise<HeliusConnection> {
    // Find existing connection with capacity
    for (const conn of this.connections) {
      if (conn.isConnected && conn.subscriptions.size < MAX_SUBSCRIPTIONS_PER_CONNECTION) {
        return conn;
      }
    }

    // All full or none exist - create new connection
    const newConn = await this.createConnection();
    this.connections.push(newConn);
    return newConn;
  }

  private async createConnection(): Promise<HeliusConnection> {
    const connection: HeliusConnection = {
      ws: null,
      subscriptions: new Map(),
      subscriptionIdToAccount: new Map(),
      isConnecting: true,
      isConnected: false,
      reconnectAttempts: 0,
      pingInterval: null,
      requestId: 0,
      pendingRequests: new Map(),
    };

    await this.connectWebSocket(connection);
    return connection;
  }

  private connectWebSocket(connection: HeliusConnection): Promise<void> {
    return new Promise((resolve, reject) => {
      console.log('[HeliusWSPool] Creating new WebSocket connection...');

      const ws = new WebSocket(this.wsEndpoint);
      connection.ws = ws;
      connection.isConnecting = true;

      ws.on('open', () => {
        console.log('[HeliusWSPool] WebSocket connected');
        connection.isConnected = true;
        connection.isConnecting = false;
        connection.reconnectAttempts = 0;

        // Start ping interval to keep connection alive
        connection.pingInterval = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.ping();
          }
        }, PING_INTERVAL_MS);

        resolve();
      });

      ws.on('message', (data: WebSocket.Data) => {
        this.handleMessage(connection, data);
      });

      ws.on('error', (error) => {
        console.error('[HeliusWSPool] WebSocket error:', error.message);
        this.onError(error);
        if (connection.isConnecting) {
          reject(error);
        }
      });

      ws.on('close', () => {
        console.log('[HeliusWSPool] WebSocket closed');
        connection.isConnected = false;
        connection.isConnecting = false;

        if (connection.pingInterval) {
          clearInterval(connection.pingInterval);
          connection.pingInterval = null;
        }

        // Attempt reconnect if we have subscriptions
        if (connection.subscriptions.size > 0) {
          this.attemptReconnect(connection);
        }
      });

      ws.on('pong', () => {
        // Connection is alive
      });
    });
  }

  private async attemptReconnect(connection: HeliusConnection): Promise<void> {
    if (connection.reconnectAttempts >= MAX_RECONNECT_ATTEMPTS) {
      console.error('[HeliusWSPool] Max reconnect attempts reached, giving up');
      // Clear all subscriptions as we can't recover
      for (const sub of connection.subscriptions.values()) {
        sub.subscriptionId = null;
      }
      return;
    }

    connection.reconnectAttempts++;
    const delay = RECONNECT_DELAY_MS * Math.pow(2, connection.reconnectAttempts - 1);
    console.log(`[HeliusWSPool] Attempting reconnect in ${delay}ms (attempt ${connection.reconnectAttempts})`);

    await new Promise(resolve => setTimeout(resolve, delay));

    try {
      await this.connectWebSocket(connection);

      // Resubscribe to all accounts
      for (const [account, sub] of connection.subscriptions) {
        const newSubId = await this.subscribeOnConnection(connection, account, sub.callback);
        sub.subscriptionId = newSubId;
      }

      console.log(`[HeliusWSPool] Reconnected and resubscribed to ${connection.subscriptions.size} accounts`);
    } catch (error) {
      console.error('[HeliusWSPool] Reconnect failed:', error);
      this.attemptReconnect(connection);
    }
  }

  private handleMessage(connection: HeliusConnection, data: WebSocket.Data): void {
    try {
      const message = JSON.parse(data.toString());

      // Handle subscription response
      if (message.id !== undefined && message.result !== undefined) {
        const pending = connection.pendingRequests.get(message.id);
        if (pending) {
          pending.resolve(message.result);
          connection.pendingRequests.delete(message.id);
        }
        return;
      }

      // Handle subscription notification
      if (message.method === 'accountNotification' && message.params) {
        const subscriptionId = message.params.subscription;
        const account = connection.subscriptionIdToAccount.get(subscriptionId);

        if (account) {
          const sub = connection.subscriptions.get(account);
          if (sub && sub.callback) {
            const accountData = message.params.result?.value;
            if (accountData) {
              sub.callback(accountData);
            }
          }
        }
      }

      // Handle errors
      if (message.error) {
        console.error('[HeliusWSPool] RPC error:', message.error);
        const pending = connection.pendingRequests.get(message.id);
        if (pending) {
          pending.reject(new Error(message.error.message || 'RPC error'));
          connection.pendingRequests.delete(message.id);
        }
      }
    } catch (error) {
      console.error('[HeliusWSPool] Error parsing message:', error);
    }
  }

  private async subscribeOnConnection(
    connection: HeliusConnection,
    account: string,
    callback: AccountUpdateCallback
  ): Promise<number> {
    // Check if already subscribed
    const existing = connection.subscriptions.get(account);
    if (existing && existing.subscriptionId !== null) {
      return existing.subscriptionId;
    }

    const requestId = ++connection.requestId;

    // Create promise for response
    const subscriptionPromise = new Promise<number>((resolve, reject) => {
      connection.pendingRequests.set(requestId, { resolve, reject });

      // Timeout after 30 seconds
      setTimeout(() => {
        if (connection.pendingRequests.has(requestId)) {
          connection.pendingRequests.delete(requestId);
          reject(new Error('Subscription timeout'));
        }
      }, 30000);
    });

    // Send subscription request
    // Use jsonParsed for token accounts to get parsed token amount
    const subscribeRequest = {
      jsonrpc: '2.0',
      id: requestId,
      method: 'accountSubscribe',
      params: [
        account,
        {
          encoding: 'jsonParsed',
          commitment: 'confirmed',
        },
      ],
    };

    if (!connection.ws || connection.ws.readyState !== WebSocket.OPEN) {
      throw new Error('WebSocket not connected');
    }

    connection.ws.send(JSON.stringify(subscribeRequest));

    const subscriptionId = await subscriptionPromise;

    // Store subscription
    connection.subscriptions.set(account, {
      account,
      callback,
      subscriptionId,
    });
    connection.subscriptionIdToAccount.set(subscriptionId, account);

    return subscriptionId;
  }
}

/**
 * Parse SOL balance from account update (in SOL, not lamports)
 */
export function parseSolBalance(update: AccountUpdate): number {
  if (update.lamports !== undefined) {
    return update.lamports / 1e9;
  }
  return 0;
}

/**
 * Parse SPL token balance from account update
 */
export function parseTokenBalance(update: AccountUpdate): number {
  const tokenAmount = update.data?.parsed?.info?.tokenAmount;
  if (tokenAmount) {
    return tokenAmount.uiAmount;
  }
  return 0;
}
