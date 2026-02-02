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
