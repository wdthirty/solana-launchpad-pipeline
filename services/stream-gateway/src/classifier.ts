/**
 * Transaction Classifier
 *
 * Classifies transactions by type and provides stream routing.
 */

export type TransactionType = 'TOKEN_CREATION' | 'SWAP' | 'MIGRATION' | 'UNKNOWN';

export interface ClassifiedTransaction {
  type: TransactionType;
  program: 'DBC' | 'DAMM_V2';
  discriminator: readonly number[];
  signature: string;
  slot: number;
  timestamp: number;
  /** Serialized transaction data for Kinesis */
  data: Buffer;
}

/**
 * Get the Kinesis stream name for a transaction type
 */
export function getStreamName(type: TransactionType): string {
  const tokensStream = process.env.KINESIS_TOKENS_STREAM || 'meteora-tokens-dev';
  const swapsStream = process.env.KINESIS_SWAPS_STREAM || 'meteora-swaps-dev';
  const migrationsStream = process.env.KINESIS_MIGRATIONS_STREAM || 'meteora-migrations-dev';

  switch (type) {
    case 'TOKEN_CREATION':
      return tokensStream;
    case 'SWAP':
      return swapsStream;
    case 'MIGRATION':
      return migrationsStream;
    default:
      throw new Error(`Unknown transaction type: ${type}`);
  }
}
