/**
 * Associated Token Account (ATA) utilities
 *
 * Derives the ATA address for a wallet + mint combination without RPC calls.
 */

import { PublicKey } from '@solana/web3.js';

const TOKEN_PROGRAM_ID = new PublicKey('TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA');
const ASSOCIATED_TOKEN_PROGRAM_ID = new PublicKey('ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL');

/**
 * Derive the Associated Token Account address for a wallet and mint
 * This is a deterministic derivation - no RPC needed
 */
export function getAssociatedTokenAddress(
  walletAddress: string,
  mintAddress: string
): string {
  const wallet = new PublicKey(walletAddress);
  const mint = new PublicKey(mintAddress);

  const [ata] = PublicKey.findProgramAddressSync(
    [wallet.toBuffer(), TOKEN_PROGRAM_ID.toBuffer(), mint.toBuffer()],
    ASSOCIATED_TOKEN_PROGRAM_ID
  );

  return ata.toBase58();
}
