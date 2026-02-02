# Architecture

Real-time Solana DEX event processing pipeline. Ingests transactions from Helius Laserstream, routes them through Kinesis, and fans out to specialized processors that parse, enrich, and persist token/swap/migration data.

## How it works

```
Helius Laserstream (gRPC)
│
│  6 filtered subscriptions
│  DBC Swap ── DBC Swap2 ── DBC Token Creation
│  DBC Migration ── DAMM v2 Swap ── DAMM v2 Swap2
│
Stream Gateway (EC2 / leader-elected)
│
│  Transforms to minimal format:
│  signature, slot, account keys (ALT-resolved),
│  relevant instructions + inner instructions
│
├──────────────────────┬──────────────────────────┐
│                      │                          │
▼                      ▼                          ▼
Kinesis Stream         Kinesis Stream             Kinesis Stream
(tokens)               (swaps, 2 shards)         (migrations)
│                      │                          │
▼                      ▼                          ▼
Token Processor        Swap Processor             Migration Processor
- Parse metadata       - EvtSwap2 decode          - Detect DBC → DAMM v2
- IPFS/Arweave fetch   - Price calculation        - Extract new pool addr
- Fee tier detection   - Volume aggregation       - Set is_migrated flag
- Pool→token mapping   - ATH tracking             - Backoff + jitter
                       - Bonding curve progress
│                      │                          │
├──────────────────────┴──────────────────────────┤
│                                                 │
▼                                                 ▼
Supabase + Redis                          Ably (WebSocket)
- PostgreSQL (source of truth)            - Live price updates
- Redis (hot cache, leader locks)         - New token alerts
- Pool mappings, token stats              - Migration events
                                          - Balance changes
Parallel services:
├── Supply Sync ── every 15min, bulk RPC, recalculates mcap
└── Balance Aggregator ── Helius WS pool, Ably presence, per-user balances
```

## Services

### Stream Gateway

Entry point. Connects to Helius Laserstream over gRPC and subscribes to 6 transaction feeds, each filtered by an 8-byte instruction discriminator at the source. This means we only receive the exact instructions we care about — DBC swaps, token creations, migrations, and DAMM v2 swaps — instead of processing the full Solana firehose.

Transforms transactions into a minimal format (signature, slot, account keys with ALT resolution, relevant instructions) and produces them to the appropriate Kinesis stream.

Uses Redis-based leader election so only one instance processes at a time, which makes zero-downtime deploys possible.

### Token Processor

Consumes from the tokens Kinesis stream. Parses `InitializeVirtualPoolWithSplToken` instructions to extract token metadata — name, symbol, decimals, fee tier, pool address. Fetches additional metadata from IPFS/Arweave URIs when available.

Handles two token types: standard meme tokens and project tokens (which have roadmaps, vesting configs, graduation thresholds). Writes to Supabase with upsert-by-address to avoid duplicates, and sets up Redis pool→token mappings so downstream processors can resolve tokens from pool addresses.

### Swap Processor

The most complex service. Parses EvtSwap2 events from inner instructions for both DBC and DAMM v2 pools. Calculates price from reserve amounts, factoring in fee structures that differ between the two pool types (DBC fees are always in SOL, DAMM v2 depends on `collectFeeMode`).

Key optimizations:
- **Two-tier cache**: local (10s TTL) → Redis (60s) → Supabase. Cuts DB reads by ~95%
- **Per-token debouncing**: max 1 DB write/sec per token. Latest price wins, volume accumulates
- **Redis pipeline batching**: groups operations to minimize round trips
- **ATH tracking**: checks and updates all-time high market cap, with burn-adjusted calculations

Also tracks bonding curve progress toward migration threshold.

### Migration Processor

Detects when tokens graduate from DBC (bonding curve) to DAMM v2 (constant product AMM). Parses the CP-AMM `InitializePoolWithDynamicConfig` instruction from inner instructions, extracts the new pool address, and updates the token record.

This is the only service that sets `is_migrated = true` — swap processor deliberately doesn't touch this flag. Uses exponential backoff with jitter for retries, and handles the race condition where a migration event arrives before the token processor has written the token.

### Supply Sync

Runs every 15 minutes. Fetches token supplies in bulk using `getMultipleAccountsInfo` (100 tokens per RPC call, so 10k tokens = 100 calls instead of 10k). Recalculates market caps, detects burns, and adjusts ATH proportionally when supply decreases.

### Balance Aggregator

Tracks real-time SOL + token balances for active users. Uses Ably presence to know which users are online, subscribes to their accounts via Helius WebSocket, and pushes balance changes. Connection pooling across WebSocket instances with periodic cleanup.

## Key patterns

### Leader election

All long-running services use Redis-based leader election (30s TTL, 10s heartbeat). Only one instance holds the lock at a time. During deploys, PM2 starts the new instance → it waits for the lock → old instance gets SIGTERM → releases lock → new instance acquires it and starts processing. No gap, no duplicates.

### Graceful shutdown

Priority-ordered:
1. Stop accepting new data
2. Release leadership lock (so successor can start immediately)
3. Flush pending writes (DB, Ably, metrics)
4. Close connections

60s timeout per service.

### Source-level filtering

Instead of subscribing to all Solana transactions and filtering in application code, we use Laserstream's discriminator-based filtering. Each subscription specifies the exact 8-byte instruction prefix it wants. This reduces ingested data by roughly 1000x.

### Deduplication

Swap processor maintains a 30-second signature window. When both SWAP and SWAP2 instructions appear in the same transaction, SWAP2 is prioritized (more accurate fee data). Migration processor uses a 5-second window.

### Kinesis over SQS

Kinesis was chosen over SQS because it supports replay — 24h retention means we can reprocess from any point if something goes wrong. Firehose automatically archives everything to S3 with 48h retention as a backup.

## Stack

- **Runtime**: Node.js / TypeScript
- **Monorepo**: pnpm workspaces + Turborepo
- **Infra**: AWS CDK (VPC, Kinesis, Firehose, S3, EC2, IAM)
- **Database**: Supabase (PostgreSQL)
- **Cache**: Upstash Redis (REST API)
- **Streaming**: Helius Laserstream (gRPC), Ably (WebSocket pub/sub)
- **Solana**: @solana/web3.js, @coral-xyz/anchor, @meteora-ag/cp-amm-sdk
- **Deploys**: PM2 + Redis leader election for zero-downtime
- **Monitoring**: CloudWatch metrics + dashboard
