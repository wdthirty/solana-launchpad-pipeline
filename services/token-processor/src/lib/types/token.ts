/**
 * Token types used across all services
 */

/**
 * Parsed Meteora swap event
 * Unified format for both DBC and DAMM v2 swaps
 */
export interface ParsedMeteoraSwap {
  /** Source program: DBC or DAMM_V2 */
  source: 'DBC' | 'DAMM_V2';

  /** Token mint address (base token) */
  tokenAddress: string;

  /** Pool address (used for token lookup) */
  poolAddress: string;

  /** Token decimals */
  tokenDecimals: number;

  /** Price in quote token per base token */
  price: number;

  /** Token amount traded */
  amount: number;

  /** Trade type from trader's perspective */
  type: 'buy' | 'sell';

  /** Unix timestamp in milliseconds */
  timestamp: number;

  /** Transaction signature */
  txSignature: string;

  /** Trader wallet address (if extractable) */
  traderWallet?: string;

  /** Quote token used */
  quoteToken: 'SOL' | 'USDC' | 'USD1';

  /** Raw fee data for fee tracking */
  rawFees?: {
    tradingFeeLamports: bigint;
    isFeesInSol?: boolean;
    includedFeeInputAmount?: bigint;
    excludedFeeInputAmount?: bigint;
  };

  /** Raw event data (for bonding curve progress) */
  rawEvent?: {
    quoteReserveAmount?: bigint;
    migrationThreshold?: bigint;
  };
}

/**
 * Token creation event data
 */
export interface TokenCreationEvent {
  /** Token mint address */
  address: string;

  /** Pool address (DBC pool) */
  poolAddress: string;

  /** Creator wallet address */
  creatorWallet: string;

  /** Token name */
  name: string;

  /** Token symbol */
  symbol: string;

  /** Token decimals (always 6 for DBC) */
  decimals: number;

  /** Initial supply (raw, with decimals) */
  supply: string;

  /** Metadata URI */
  metadataUri?: string;

  /** Parsed metadata */
  metadata?: {
    logo?: string;
    description?: string;
  };

  /** Transaction signature */
  txSignature: string;

  /** Block timestamp */
  timestamp: number;

  /** DBC config address (fee tier) */
  dbcConfigAddress?: string;
}

/**
 * Migration event data
 */
export interface MigrationEvent {
  /** Token mint address */
  tokenAddress: string;

  /** Original DBC pool address */
  dbcPoolAddress: string;

  /** New DAMM v2 pool address */
  dammV2PoolAddress: string;

  /** Transaction signature */
  txSignature: string;

  /** Block timestamp */
  timestamp: number;
}

/**
 * Token data stored in database
 */
export interface Token {
  address: string;
  name: string;
  symbol: string;
  decimals: number;
  supply: string;
  pool_address: string;
  damm_v2_pool_address?: string;
  creator_wallet: string;
  metadata?: {
    logo?: string;
    description?: string;
  };
  current_price?: number;
  market_cap?: number;
  volume_24h?: number;
  price_change_24h?: number;
  price_change_1h?: number;
  last_trade_time?: string;
  last_trade_price?: number;
  bonding_curve_progress?: number;
  is_migrated: boolean;
  is_active: boolean;
  created_at: string;
  updated_at: string;
}

/**
 * Token update for Ably publishing
 */
export interface TokenUpdate {
  address: string;
  updates: {
    current_price?: number;
    market_cap?: number;
    volume_24h?: number;
    price_change_24h?: number;
    price_change_1h?: number;
    last_trade_time?: number;
    last_trade_price?: number;
    bonding_curve_progress?: number;
    quote_reserve_amount?: number;
    migration_threshold?: number;
    is_migrated?: boolean;
    name?: string;
    symbol?: string;
    logo?: string;
    description?: string;
    creator_wallet?: string;
    created_at?: string;
  };
}

/**
 * Fee tracking event
 */
export interface FeeEvent {
  tokenAddress: string;
  creatorWallet: string;
  feeLamports: bigint;
  source: 'DBC' | 'DAMM_V2';
  txSignature: string;
  timestamp: number;
}
