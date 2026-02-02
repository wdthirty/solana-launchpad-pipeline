/**
 * Meteora Program Constants
 * From /reference/lib/meteora/constants.ts
 *
 * Contains program IDs and discriminators for DBC and DAMM v2
 */

import { PublicKey } from '@solana/web3.js';

/**
 * Dynamic Bonding Curve (DBC) Program ID
 * Mainnet-beta and Devnet
 */
export const METEORA_DBC_PROGRAM_ID = new PublicKey(
  'dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN'
);

/**
 * DBC Pool Authority
 * Used for transaction filtering in Laserstream subscriptions
 */
export const METEORA_DBC_POOL_AUTHORITY = new PublicKey(
  'FhVo3mqL8PW5pH5U2CN4XE33DokiyZnUwuGpH2hmHLuM'
);

/**
 * DAMM V2 Program ID
 * Constant Product AMM
 */
export const METEORA_DAMM_V2_PROGRAM_ID = new PublicKey(
  'cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG'
);

/**
 * Instruction Discriminators
 * First 8 bytes of sha256("global:instruction_name")
 * Used for Laserstream subscription filters
 */
export const INSTRUCTION_DISCRIMINATORS = {
  // Swap instructions (BOTH must be monitored)
  SWAP: [248, 198, 158, 145, 225, 117, 135, 200] as const,     // Legacy swap (Jupiter, older integrations)
  SWAP2: [65, 75, 63, 76, 235, 91, 91, 136] as const,          // Newer swap instruction

  // Token creation instructions
  INITIALIZE_POOL_SPL: [140, 85, 215, 176, 102, 54, 104, 79] as const,
  INITIALIZE_POOL_TOKEN2022: [169, 118, 51, 78, 145, 110, 220, 155] as const,

  // Migration/graduation instructions
  MIGRATE_METEORA_DAMM: [27, 1, 48, 22, 180, 63, 118, 217] as const,
  MIGRATION_DAMM_V2: [156, 169, 230, 103, 53, 228, 80, 64] as const,
} as const;

/**
 * Event Discriminators
 * First 8 bytes of sha256("event:EventName")
 * Used for parsing CPI logs from transactions
 *
 * NOTE: These are DIFFERENT from instruction discriminators!
 * Instructions use sha256("global:name"), events use sha256("event:Name")
 */
export const EVENT_DISCRIMINATORS = {
  // DBC EvtSwap (v1 - legacy, used by Jupiter)
  DBC_EVT_SWAP: Buffer.from([27, 60, 21, 213, 138, 170, 187, 147]),

  // DBC EvtSwap2 (v2 - newer format, current)
  DBC_EVT_SWAP2: Buffer.from([189, 66, 51, 168, 38, 80, 117, 153]),

  // DAMM v2 EvtSwap discriminator (same as DBC v1)
  DAMM_V2_EVT_SWAP: Buffer.from([27, 60, 21, 213, 138, 170, 187, 147]),

  // DAMM v2 EvtSwap2 discriminator (same as DBC v2, recommended by Meteora)
  DAMM_V2_EVT_SWAP2: Buffer.from([189, 66, 51, 168, 38, 80, 117, 153]),
} as const;

/**
 * Trade Direction (from trader's perspective)
 *
 * DAMM v2 / CP-AMM semantics:
 * - trade_direction 0 = A→B = sell base (token A) for quote (token B) = SELL
 * - trade_direction 1 = B→A = buy base (token A) with quote (token B) = BUY
 *
 * DBC semantics (from pool's perspective):
 * - TradeDirection 0 = Pool buys from trader = Trader SELLS
 * - TradeDirection 1 = Pool sells to trader = Trader BUYS
 *
 * Both programs use the same convention: 0 = SELL, 1 = BUY (from trader's perspective)
 */
export enum TradeDirection {
  /** A→B: Sell base token for quote token (trade_direction = 0) */
  SELL = 0,
  /** B→A: Buy base token with quote token (trade_direction = 1) */
  BUY = 1,
}

/**
 * Collect Fee Mode
 * Determines where fees are deducted from
 */
export enum CollectFeeMode {
  /** Fees deducted from quote token */
  EXCLUDE_FROM_INPUT = 0,
  /** Fees deducted from output token */
  INCLUDE_IN_INPUT = 1,
}

/**
 * SOL and common token addresses
 */
export const NATIVE_SOL_MINT = new PublicKey('So11111111111111111111111111111111111111112');
export const USDC_MINT = new PublicKey('EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v');
export const USD1_MINT = new PublicKey('USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB');

/**
 * Default token supply for DBC tokens (1 billion with 6 decimals)
 */
export const DEFAULT_DBC_SUPPLY = BigInt(1_000_000_000) * BigInt(1_000_000); // 1B * 10^6

/**
 * DBC token decimals (always 6)
 */
export const DBC_TOKEN_DECIMALS = 6;

/**
 * SOL decimals
 */
export const SOL_DECIMALS = 9;

/**
 * USDC decimals
 */
export const USDC_DECIMALS = 6;

/**
 * USD1 decimals
 */
export const USD1_DECIMALS = 6;
