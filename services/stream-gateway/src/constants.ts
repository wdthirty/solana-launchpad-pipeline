/**
 * Meteora Program Constants
 *
 * These constants define the Meteora programs and instruction discriminators
 * used for filtering Laserstream subscriptions.
 */

import { PublicKey } from '@solana/web3.js';
import bs58 from 'bs58';

/**
 * Dynamic Bonding Curve (DBC) Program ID
 */
export const METEORA_DBC_PROGRAM_ID = new PublicKey(
  'dbcij3LWUppWqq96dh6gJWwBifmcGfLSB5D4DuSMaqN'
);

/**
 * DAMM V2 Program ID (Constant Product AMM)
 */
export const METEORA_DAMM_V2_PROGRAM_ID = new PublicKey(
  'cpamdpZCGKUy5JxQXB4dcpGPiikHawvSWAd6mEn1sGG'
);

/**
 * Known token mints for quote token detection
 */
export const SOL_MINT = 'So11111111111111111111111111111111111111112';
export const USDC_MINT = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
export const USD1_MINT = 'USD1ttGY1N17NEEHLmELoaybftRBUSErhqYiQzvEmuB';

/**
 * Instruction Discriminators (first 8 bytes of instruction data)
 *
 * These are used for Laserstream subscription filters to receive only
 * relevant transactions at the gRPC level.
 *
 * We use 6 subscriptions total:
 * - DBC SWAP: Legacy swaps (Jupiter, older integrations)
 * - DBC SWAP2: Newer direct swaps
 * - DBC INITIALIZE_POOL_SPL: Token creation
 * - DBC MIGRATION_DAMM_V2: Migrations
 * - DAMM v2 SWAP: Post-migration swaps (legacy instruction)
 * - DAMM v2 SWAP2: Post-migration swaps (newer instruction)
 */
export const INSTRUCTION_DISCRIMINATORS = {
  // SWAP - Legacy swap instruction (Jupiter, older integrations)
  SWAP: [248, 198, 158, 145, 225, 117, 135, 200] as const,

  // SWAP2 - Newer swap instruction (used by both DBC and DAMM v2)
  SWAP2: [65, 75, 63, 76, 235, 91, 91, 136] as const,

  // Token creation (DBC only)
  INITIALIZE_POOL_SPL: [140, 85, 215, 176, 102, 54, 104, 79] as const,

  // Migration from DBC to DAMM v2 (DBC only)
  MIGRATION_DAMM_V2: [156, 169, 230, 103, 53, 228, 80, 64] as const,
} as const;

/**
 * Event Discriminators (for parsing inner instructions)
 *
 * These are used to find swap events in innerInstructions.
 */
export const EVENT_DISCRIMINATORS = {
  // EvtSwap2 event - emitted by both DBC and DAMM v2 swaps
  EVT_SWAP2: [189, 66, 51, 168, 38, 80, 117, 153] as const,
} as const;

/**
 * Convert a binary public key to base58 string
 */
export function pubkeyToBase58(data: Uint8Array): string {
  return bs58.encode(data);
}

/**
 * Convert a binary signature to base58 string
 */
export function signatureToBase58(data: Uint8Array): string {
  return bs58.encode(data);
}

/**
 * Platform signer address for token filtering
 * Only token creations signed by this address are processed
 */
export const PLATFORM_SIGNER_ADDRESS = 'YOUR_PLATFORM_SIGNER_ADDRESS';
