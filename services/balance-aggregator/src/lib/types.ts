/**
 * Balance Aggregator Types
 */

export interface PlatformToken {
  address: string; // mint address
  symbol: string;
  name: string;
  decimals: number;
}

export interface TokenAccountSubscription {
  tokenAccount: string; // ATA address
  mint: string; // token mint
  subscriptionId: number | null;
  connectionIndex: number;
}

export interface ActiveUser {
  userId: string;
  wallet: string;

  // SOL subscription
  solSubscriptionId: number | null;
  solConnectionIndex: number;
  solBalance: number;

  // Token subscriptions (mint → subscription info)
  tokenSubscriptions: Map<string, TokenAccountSubscription>;
  tokenBalances: Map<string, number>; // mint → balance (UI amount)
}

export interface BalanceUpdate {
  wallet: string;
  sol: number;
  tokens: TokenBalance[];
  timestamp: number;
}

export interface TokenBalance {
  mint: string;
  symbol: string;
  name: string;
  amount: number;
  decimals: number;
}

export interface PresenceMember {
  wallet: string;
  userId: string;
}

export interface TokenAcquiredEvent {
  userId: string;
  wallet: string;
  mint: string;
}

export interface ServiceStats {
  activeUsers: number;
  totalSubscriptions: number;
  platformTokens: number;
  solUpdatesReceived: number;
  tokenUpdatesReceived: number;
  balancePublishes: number;
  errors: number;
  startTime: number;
}
