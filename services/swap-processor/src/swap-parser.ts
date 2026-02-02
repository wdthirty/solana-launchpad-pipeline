/**
 * Swap Parser
 *
 * Parses swap transactions from Kinesis records.
 * Extracts swap events from DBC and DAMM v2 programs.
 *
 * Price Calculation (per Meteora docs):
 * - DBC: price = excludedFeeInputAmount / outputAmount (adjusted for decimals)
 * - DAMM v2:
 *   - if feeOnInput: price = excludedFeeInputAmount / outputAmount
 *   - if !feeOnInput: price = excludedFeeInputAmount / (outputAmount + totalFees)
 *
 * Decimal conversion happens DURING ratio calculation, not after!
 */

import bs58 from 'bs58';
import {
  EVENT_DISCRIMINATORS,
  METEORA_DBC_PROGRAM_ID,
  METEORA_DAMM_V2_PROGRAM_ID,
} from './lib/index.js';

export interface ParsedSwap {
  source: 'DBC' | 'DAMM_V2';
  tokenAddress: string;
  poolAddress: string;
  tokenDecimals: number;
  price: number;
  amount: number;
  type: 'buy' | 'sell';
  timestamp: number;
  txSignature: string;
  traderWallet?: string;
  solAmount: number;
  quoteToken: 'SOL' | 'USDC';
  fees: {
    trading: number;
    protocol: number;
    referral: number;
    total: number;
  };
  rawFees?: {
    tradingFeeLamports: bigint;
    includedFeeInputAmount?: bigint;
    excludedFeeInputAmount?: bigint;
    isFeesInSol?: boolean;
  };
}

// SOL mint address
const SOL_MINT = 'So11111111111111111111111111111111111111112';
const USDC_MINT = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';

/**
 * Parse a swap from a Kinesis record
 * The record contains the raw transaction data from Stream Gateway
 */
export function parseSwapFromRecord(data: Buffer): ParsedSwap | null {
  try {
    const json = JSON.parse(data.toString());
    return parseSwapFromTransaction(json);
  } catch (error) {
    console.error('[SwapParser] Failed to parse record:', error);
    return null;
  }
}

/**
 * Kinesis transaction format from Stream Gateway
 * This matches the KinesisTransactionPayload interface in stream-gateway
 */
interface PackagedTransaction {
  slot: number;
  signature: string;
  success: boolean;
  quoteToken?: 'SOL' | 'USDC';
  instructionType?: 'SWAP' | 'SWAP2';
  accountKeys: string[];  // base58 encoded, at root level
  instructions: Array<{
    programIndex: number;
    accountIndexes: number[];
    data: string; // base64 encoded
  }>;
  innerInstructions: Array<{
    index: number;
    instructions: Array<{
      programIndex: number;
      accountIndexes: number[];
      data: string; // base64 encoded
    }>;
  }>;
  logMessages?: string[];
  // Legacy format support
  meta?: {
    err: unknown | null;
    logMessages?: string[];
    innerInstructions?: Array<{
      index: number;
      instructions: Array<{
        programIdIndex: number;
        accounts: number[];
        data: string;
      }>;
    }>;
    postTokenBalances?: Array<{
      mint: string;
      uiTokenAmount?: { decimals: number };
    }>;
  };
  message?: {
    accountKeys?: string[];
  };
}

/**
 * Parse swap from transaction data
 * Handles the new packaged format from Stream Gateway
 */
function parseSwapFromTransaction(txData: unknown): ParsedSwap | null {
  const tx = txData as PackagedTransaction;

  // Validate required fields - new format uses success field, legacy uses meta.err
  if (tx.success === false) return null;
  if (tx.meta?.err) return null;

  // Get signature (already base58 in new format from stream-gateway)
  const signature = tx.signature || 'unknown';

  // Get log messages - new format has at root, legacy has in meta
  const logs = tx.logMessages || tx.meta?.logMessages || [];

  // Get inner instructions - new format has at root, legacy has in meta
  const innerInstructions = tx.innerInstructions || tx.meta?.innerInstructions || [];

  // Create a normalized structure for the extraction functions
  const normalizedTx = {
    meta: {
      ...tx.meta,
      innerInstructions,
      logMessages: logs,
      postTokenBalances: tx.meta?.postTokenBalances || [],
    },
    message: tx.message,
    signature,
    accountKeys: tx.accountKeys || tx.message?.accountKeys || [],
  };

  // Try to extract DBC event first
  const dbcSwap = extractDBCSwap(normalizedTx, signature, logs);
  if (dbcSwap) return dbcSwap;

  // Try DAMM v2
  const dammSwap = extractDAMMv2Swap(normalizedTx, signature, logs);
  if (dammSwap) return dammSwap;

  return null;
}

/**
 * Extract DBC swap from transaction
 */
function extractDBCSwap(
  update: unknown,
  signature: string,
  logs: string[]
): ParsedSwap | null {
  // Check if this is a DBC transaction
  const isDBC = logs.some(log =>
    log.includes(METEORA_DBC_PROGRAM_ID.toBase58())
  );
  if (!isDBC) return null;

  // Access the normalized structure (already extracted in parseSwapFromTransaction)
  const normalized = update as { meta: any; message: any; signature: string };
  const meta = normalized.meta;
  const innerInstructions = meta?.innerInstructions || [];

  // DBC events are emitted via CPI to the event authority
  // Look for event data with EvtSwap2 discriminator
  for (const inner of innerInstructions) {
    for (const ix of inner.instructions || []) {
      const data = ix.data;
      if (!data) continue;

      // Data is base64 encoded in the new format
      let dataBytes: Uint8Array;
      try {
        dataBytes = Buffer.from(data, 'base64');
      } catch {
        // Fallback to bs58 if not base64
        try {
          dataBytes = bs58.decode(data);
        } catch {
          continue;
        }
      }

      // Try EvtSwap2 directly first
      if (matchesDiscriminator(dataBytes, EVENT_DISCRIMINATORS.DBC_EVT_SWAP2)) {
        return parseDBCEvtSwap2(dataBytes, normalized, signature, meta);
      }

      // Try skipping 8 bytes for CPI wrapper (some events have outer wrapper)
      if (dataBytes.length > 8) {
        const dataSkipped = dataBytes.slice(8);
        if (matchesDiscriminator(dataSkipped, EVENT_DISCRIMINATORS.DBC_EVT_SWAP2)) {
          return parseDBCEvtSwap2(dataSkipped, normalized, signature, meta);
        }
      }
    }
  }

  return null;
}

/**
 * Parse DBC EvtSwap2 event
 */
function parseDBCEvtSwap2(
  eventData: Uint8Array,
  update: unknown,
  signature: string,
  meta: any
): ParsedSwap | null {
  try {
    // EvtSwap2 layout (after 8-byte discriminator):
    // pool: Pubkey (32)
    // tradeDirection: u8 (1)
    // swapResult: struct
    //   outputAmount: u64 (8)
    //   tradingFee: u64 (8)
    //   protocolFee: u64 (8)
    //   referralFee: u64 (8)
    //   includedFeeInputAmount: u64 (8)
    //   excludedFeeInputAmount: u64 (8)
    //   reserved: [u64; 4] (32)

    let offset = 8; // Skip discriminator

    // Pool address
    const poolBytes = eventData.slice(offset, offset + 32);
    const poolAddress = bs58.encode(Buffer.from(poolBytes));
    offset += 32;

    // Trade direction (0 = sell, 1 = buy)
    const tradeDirection = eventData[offset];
    offset += 1;

    // Swap result
    const dv = new DataView(eventData.buffer, eventData.byteOffset);

    const outputAmount = dv.getBigUint64(offset, true);
    offset += 8;
    const tradingFee = dv.getBigUint64(offset, true);
    offset += 8;
    const protocolFee = dv.getBigUint64(offset, true);
    offset += 8;
    const referralFee = dv.getBigUint64(offset, true);
    offset += 8;
    const includedFeeInputAmount = dv.getBigUint64(offset, true);
    offset += 8;
    const excludedFeeInputAmount = dv.getBigUint64(offset, true);

    // Token mint is optional - processor will resolve via poolToToken mapping
    // We only use this for decimals lookup as a fallback
    const tokenMint = getTokenMintFromBalances(meta);

    // Default to 6 decimals for DBC tokens (per CLAUDE.md)
    const tokenDecimals = tokenMint ? getTokenDecimals(meta, tokenMint) : 6;
    const hasUSDC = hasUSDCInBalances(meta);
    const quoteDecimals = hasUSDC ? 6 : 9;

    // Determine buy/sell
    const isBuy = tradeDirection === 1;

    // Anti-sniper fee adjustment
    const hasAntiSniperFees = excludedFeeInputAmount !== includedFeeInputAmount;
    let adjustedOutputAmount: bigint;

    if (hasAntiSniperFees) {
      adjustedOutputAmount = outputAmount;
    } else {
      adjustedOutputAmount = outputAmount + tradingFee + protocolFee + referralFee;
    }

    // Calculate amounts with decimals DURING ratio calculation
    let tokenAmount: number;
    let quoteAmount: number;

    if (isBuy) {
      tokenAmount = Number(adjustedOutputAmount) / Math.pow(10, tokenDecimals);
      quoteAmount = Number(excludedFeeInputAmount) / Math.pow(10, quoteDecimals);
    } else {
      tokenAmount = Number(excludedFeeInputAmount) / Math.pow(10, tokenDecimals);
      quoteAmount = Number(adjustedOutputAmount) / Math.pow(10, quoteDecimals);
    }

    const price = quoteAmount / tokenAmount;

    if (!Number.isFinite(price) || price <= 0) return null;
    if (tokenAmount <= 0) return null;

    // Get trader wallet from the normalized structure
    // Stream-gateway sends accountKeys at root level as base58 strings
    const normalized = update as { meta: any; message: any; signature: string; accountKeys?: string[] };
    const accountKeys = normalized.accountKeys || normalized.message?.accountKeys || [];
    let traderWallet: string | undefined;

    if (accountKeys[0]) {
      // Account keys are already base58 strings from stream-gateway
      traderWallet = accountKeys[0];
    }

    return {
      source: 'DBC',
      tokenAddress: tokenMint || poolAddress, // Use poolAddress as placeholder; processor resolves via poolToToken
      poolAddress,
      tokenDecimals,
      price,
      amount: tokenAmount,
      type: isBuy ? 'buy' : 'sell',
      timestamp: Date.now(),
      txSignature: signature,
      traderWallet,
      solAmount: quoteAmount,
      quoteToken: hasUSDC ? 'USDC' : 'SOL',
      fees: {
        trading: Number(tradingFee) / Math.pow(10, quoteDecimals),
        protocol: Number(protocolFee) / Math.pow(10, quoteDecimals),
        referral: Number(referralFee) / Math.pow(10, quoteDecimals),
        total: (Number(tradingFee) + Number(protocolFee) + Number(referralFee)) / Math.pow(10, quoteDecimals),
      },
      rawFees: {
        tradingFeeLamports: tradingFee,
        includedFeeInputAmount,
        excludedFeeInputAmount,
        isFeesInSol: true, // DBC fees always in SOL
      },
    };
  } catch (error) {
    console.error('[SwapParser] Failed to parse DBC EvtSwap2:', error);
    return null;
  }
}

/**
 * Extract DAMM v2 swap from transaction
 */
function extractDAMMv2Swap(
  update: unknown,
  signature: string,
  logs: string[]
): ParsedSwap | null {
  // Check if this is a DAMM v2 transaction
  const isDAMMv2 = logs.some(log =>
    log.includes(METEORA_DAMM_V2_PROGRAM_ID.toBase58())
  );
  if (!isDAMMv2) return null;

  // Access the normalized structure (already extracted in parseSwapFromTransaction)
  const normalized = update as { meta: any; message: any; signature: string };
  const meta = normalized.meta;
  const innerInstructions = meta?.innerInstructions || [];

  // Look for EvtSwap2 event
  for (const inner of innerInstructions) {
    for (const ix of inner.instructions || []) {
      const data = ix.data;
      if (!data) continue;

      // Data is base64 encoded in the new format
      let dataBytes: Uint8Array;
      try {
        dataBytes = Buffer.from(data, 'base64');
      } catch {
        // Fallback to bs58 if not base64
        try {
          dataBytes = bs58.decode(data);
        } catch {
          continue;
        }
      }

      // DAMM v2 wraps events in a CPI structure with outer discriminator [228, 69, 165, 46, 81, 203, 154, 29]
      // The actual event starts at byte 8
      const DAMM_CPI_WRAPPER_DISC = [228, 69, 165, 46, 81, 203, 154, 29];

      // Check if it has the CPI wrapper
      if (dataBytes.length >= 16 && matchesCPIWrapper(dataBytes, DAMM_CPI_WRAPPER_DISC)) {
        const dataAfterWrapper = dataBytes.slice(8);
        if (matchesDiscriminator(dataAfterWrapper, EVENT_DISCRIMINATORS.DAMM_V2_EVT_SWAP2)) {
          return parseDAMMv2EvtSwap2(dataAfterWrapper, normalized, signature, meta);
        }
      }

      // Try direct EvtSwap2 match (without wrapper)
      if (matchesDiscriminator(dataBytes, EVENT_DISCRIMINATORS.DAMM_V2_EVT_SWAP2)) {
        return parseDAMMv2EvtSwap2(dataBytes, normalized, signature, meta);
      }
    }
  }

  return null;
}

/**
 * Check if data starts with a CPI wrapper discriminator
 */
function matchesCPIWrapper(data: Uint8Array, wrapper: number[]): boolean {
  if (data.length < 8) return false;
  for (let i = 0; i < 8; i++) {
    if (data[i] !== wrapper[i]) return false;
  }
  return true;
}

/**
 * Parse DAMM v2 EvtSwap2 event
 */
function parseDAMMv2EvtSwap2(
  eventData: Uint8Array,
  _update: unknown,
  signature: string,
  meta: any
): ParsedSwap | null {
  try {
    // DAMM v2 EvtSwap2 layout (after 8-byte discriminator):
    // pool: Pubkey (32)
    // user: Pubkey (32)
    // inputAmount: u64 (8)
    // outputAmount: u64 (8)
    // collectFeeMode: u8 (1)
    // tradeDirection: u8 (1)
    // timestamp: i64 (8)
    // swapResult: struct
    //   includedFeeInputAmount: u64 (8)
    //   excludedFeeInputAmount: u64 (8)
    //   tradingFee: u64 (8)
    //   protocolFee: u64 (8)
    //   partnerFee: u64 (8)
    //   referralFee: u64 (8)

    let offset = 8;
    const dv = new DataView(eventData.buffer, eventData.byteOffset);

    // Pool
    const poolBytes = eventData.slice(offset, offset + 32);
    const poolAddress = bs58.encode(Buffer.from(poolBytes));
    offset += 32;

    // User (trader)
    const userBytes = eventData.slice(offset, offset + 32);
    const traderWallet = bs58.encode(Buffer.from(userBytes));
    offset += 32;

    // Input/output amounts
    const inputAmount = dv.getBigUint64(offset, true);
    offset += 8;
    const outputAmount = dv.getBigUint64(offset, true);
    offset += 8;

    // Modes
    const collectFeeMode = eventData[offset];
    offset += 1;
    const tradeDirection = eventData[offset];
    offset += 1;

    // Timestamp
    const timestamp = Number(dv.getBigInt64(offset, true));
    offset += 8;

    // Swap result
    const includedFeeInputAmount = dv.getBigUint64(offset, true);
    offset += 8;
    const excludedFeeInputAmount = dv.getBigUint64(offset, true);
    offset += 8;
    const tradingFee = dv.getBigUint64(offset, true);
    offset += 8;
    const protocolFee = dv.getBigUint64(offset, true);
    offset += 8;
    const partnerFee = dv.getBigUint64(offset, true);
    offset += 8;
    const referralFee = dv.getBigUint64(offset, true);

    // DAMM v2 pools use SOL as quote
    const quoteDecimals = 9;

    // Get base token from balances
    const baseMint = getTokenMintFromBalances(meta);
    const baseDecimals = baseMint ? getTokenDecimals(meta, baseMint) : 6;

    // Trade direction: 0 = A→B (sell), 1 = B→A (buy)
    const isBuy = tradeDirection === 1;

    // Calculate price using Meteora's formula
    const totalFees = tradingFee + protocolFee + partnerFee + referralFee;
    const feeOnInput = (collectFeeMode === 1 && tradeDirection === 1);

    let price: number;

    if (feeOnInput) {
      // Fees deducted from input
      const inputAmountRaw = Number(excludedFeeInputAmount);
      const outputAmountRaw = Number(outputAmount);
      const meteoraRatio = (inputAmountRaw / Math.pow(10, isBuy ? quoteDecimals : baseDecimals)) /
                           (outputAmountRaw / Math.pow(10, isBuy ? baseDecimals : quoteDecimals));
      price = isBuy ? meteoraRatio : (1 / meteoraRatio);
    } else {
      // Fees deducted from output
      const inputAmountRaw = Number(excludedFeeInputAmount);
      const outputAmountRaw = Number(outputAmount + totalFees);
      const meteoraRatio = (inputAmountRaw / Math.pow(10, isBuy ? quoteDecimals : baseDecimals)) /
                           (outputAmountRaw / Math.pow(10, isBuy ? baseDecimals : quoteDecimals));
      price = isBuy ? meteoraRatio : (1 / meteoraRatio);
    }

    const baseAmount = isBuy
      ? Number(outputAmount) / Math.pow(10, baseDecimals)
      : Number(inputAmount) / Math.pow(10, baseDecimals);

    const quoteAmount = isBuy
      ? Number(excludedFeeInputAmount) / Math.pow(10, quoteDecimals)
      : Number(outputAmount) / Math.pow(10, quoteDecimals);

    if (!Number.isFinite(price) || price <= 0) return null;
    if (baseAmount <= 0) return null;

    // Determine if fees are in SOL
    // collectFeeMode=1: fees collected only in token B (SOL) - tradingFee is in lamports
    // collectFeeMode=0: fees collected in both tokens - not used by our pools
    const isFeesInSol = collectFeeMode === 1;

    return {
      source: 'DAMM_V2',
      tokenAddress: baseMint || poolAddress,
      poolAddress,
      tokenDecimals: baseDecimals,
      price,
      amount: baseAmount,
      type: isBuy ? 'buy' : 'sell',
      timestamp,
      txSignature: signature,
      traderWallet,
      solAmount: quoteAmount,
      quoteToken: 'SOL',
      fees: {
        trading: Number(tradingFee) / Math.pow(10, quoteDecimals),
        protocol: Number(protocolFee) / Math.pow(10, quoteDecimals),
        referral: Number(referralFee) / Math.pow(10, quoteDecimals),
        total: Number(totalFees) / Math.pow(10, quoteDecimals),
      },
      rawFees: {
        tradingFeeLamports: tradingFee,
        includedFeeInputAmount,
        excludedFeeInputAmount,
        isFeesInSol,
      },
    };
  } catch (error) {
    console.error('[SwapParser] Failed to parse DAMM v2 EvtSwap2:', error);
    return null;
  }
}

// Helper functions

function matchesDiscriminator(data: Uint8Array, discriminator: Uint8Array | Buffer | readonly number[]): boolean {
  if (data.length < 8) return false;
  for (let i = 0; i < 8; i++) {
    if (data[i] !== discriminator[i]) return false;
  }
  return true;
}

function getTokenMintFromBalances(meta: any): string | null {
  const postBalances = meta?.postTokenBalances || [];

  for (const balance of postBalances) {
    const mint = balance.mint;
    if (mint && mint !== SOL_MINT) {
      return mint;
    }
  }

  return null;
}

function getTokenDecimals(meta: any, mint: string): number {
  const postBalances = meta?.postTokenBalances || [];

  for (const balance of postBalances) {
    if (balance.mint === mint) {
      return balance.uiTokenAmount?.decimals || 6;
    }
  }

  return 6; // Default for platform tokens
}

function hasUSDCInBalances(meta: any): boolean {
  const postBalances = meta?.postTokenBalances || [];

  for (const balance of postBalances) {
    if (balance.mint === USDC_MINT) {
      return true;
    }
  }

  return false;
}
