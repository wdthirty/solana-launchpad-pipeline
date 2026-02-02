/**
 * Ably Configuration
 * Real-time pub/sub channels for token feed
 */

import type * as Ably from 'ably';

/**
 * Ably channel names
 */
export const ABLY_CHANNELS = {
  // Legacy channels (backwards compatibility)
  TOKENS_NEW: 'tokens:new',
  TOKENS_PRICE_UPDATES: 'tokens:price-updates',
  TOKENS_TRENDING: 'tokens:trending',

  // Unified updates channel (all platform token updates)
  TOKENS_UPDATES: 'tokens:updates',

  // Category-specific channels
  TOKENS_NEWLY_CREATED: 'tokens:newly-created',
  TOKENS_LAST_TRADED: 'tokens:last-traded',
  TOKENS_TOP_GAINERS: 'tokens:top-gainers',

  // System status
  SYSTEM_STATUS: 'system:status',
} as const;

/**
 * Event types for each channel
 */
export const ABLY_EVENTS = {
  // Legacy events
  TOKEN_CREATED: 'token-created',
  PRICE_UPDATE: 'price-update',
  BULK_PRICE_UPDATE: 'bulk-price-update',
  TRENDING_UPDATE: 'trending-update',

  // Category-specific events
  TOKEN_UPDATED: 'TOKEN_UPDATED',

  // System events
  SERVICE_ONLINE: 'service-online',
  SERVICE_OFFLINE: 'service-offline',
} as const;

/**
 * Get Ably server-side client (lazy loaded)
 */
export async function getAblyServerClient(): Promise<Ably.Rest> {
  const apiKey = process.env.ABLY_API_KEY;

  if (!apiKey) {
    throw new Error('ABLY_API_KEY environment variable is required');
  }

  const AblyModule = await import('ably');
  return new AblyModule.Rest({ key: apiKey });
}

/**
 * Get Ably realtime client
 */
export async function getAblyRealtimeClient(): Promise<Ably.Realtime> {
  const apiKey = process.env.ABLY_API_KEY;

  if (!apiKey) {
    throw new Error('ABLY_API_KEY environment variable is required');
  }

  const AblyModule = await import('ably');
  return new AblyModule.Realtime({ key: apiKey });
}
