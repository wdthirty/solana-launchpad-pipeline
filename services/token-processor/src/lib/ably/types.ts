/**
 * Ably Event Types
 */

export interface TokenCreatedEvent {
  address: string;
  name: string;
  symbol: string;
  creator_wallet: string;
  logo?: string;
  timestamp?: number;
  // Grace period info for frontend
  grace_mode_enabled?: boolean;
  fee_tier_bp?: number | null;
  launch_timestamp?: string | null;  // ISO timestamp if grace mode enabled
  // Project token fields
  token_type?: 'meme' | 'project';
  category?: string;
  industry?: string;
  stage?: string;
}

export interface PriceUpdateEvent {
  address: string;
  current_price: number;
  market_cap?: number;
  volume_24h?: number;
  price_change_24h?: number;
  price_change_1h?: number;
  last_trade_time?: number;
  timestamp?: number;
}

export interface BulkPriceUpdateEvent {
  updates: PriceUpdateEvent[];
  timestamp: number;
  count: number;
}

export interface TrendingTokensEvent {
  tokens: Array<{
    address: string;
    name: string;
    symbol: string;
    current_price: number;
    volume_24h: number;
    price_change_24h: number;
  }>;
  timestamp?: number;
}

export interface TokenUpdateEvent {
  address: string;
  updates: Record<string, unknown>;
  timestamp: number;
}

export interface ServiceStatusEvent {
  service: string;
  status: 'online' | 'offline';
  timestamp: number;
}
