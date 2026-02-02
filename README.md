# Solana Launchpad Pipeline

Real-time event processing pipeline for Solana DEX activity. Ingests on-chain transactions via gRPC streaming, routes them through Kinesis, and fans out to specialized microservices that handle token creation, swap processing, migrations, and balance tracking.

Built on AWS with TypeScript. Handles thousands of transactions per second with sub-second latency. Every processor fans out to Ably (WebSocket pub/sub), so frontend clients get live price updates, new token alerts, migration events, and balance changes pushed to them in real time — no polling.

```
Helius Laserstream (gRPC)
│
│  Instruction-level filtering (8-byte discriminators)
│  Only receives swaps, token creations, migrations
│
Stream Gateway (EC2 / leader-elected)
│
├──────────────────────┬──────────────────────────┐
│                      │                          │
▼                      ▼                          ▼
Kinesis                Kinesis                    Kinesis
(tokens)               (swaps, 2 shards)         (migrations)
│                      │                          │
▼                      ▼                          ▼
Token Processor        Swap Processor             Migration Processor
│                      │                          │
├──────────────────────┴──────────────────────────┤
│                                                 │
▼                                                 ▼
Supabase + Redis                          Ably (WebSocket)
- PostgreSQL (source of truth)            - Live prices to clients
- Redis (hot cache, leader locks)         - New token alerts
- Token stats, pool mappings              - Migration events
                                          - Balance changes

Parallel:
├── Supply Sync ── bulk RPC every 15min, recalculates mcap
└── Balance Aggregator ── Helius WS, Ably presence, per-user tracking
```

**[Full architecture breakdown →](ARCHITECTURE.md)**

## Services

| Service | What it does |
|---------|-------------|
| **Stream Gateway** | Subscribes to 6 Laserstream feeds filtered by instruction discriminator. Produces to Kinesis. Leader election for zero-downtime deploys. |
| **Token Processor** | Parses new token creations. Extracts metadata from on-chain data + IPFS/Arweave. Writes to Supabase, sets up Redis pool mappings. |
| **Swap Processor** | High-volume swap parsing across DBC and DAMM v2 pools. Price calculation, volume aggregation, ATH tracking. Two-tier cache, per-token debouncing. |
| **Migration Processor** | Detects bonding curve → AMM migrations. Updates pool addresses and migration status. |
| **Supply Sync** | Periodic bulk supply refresh via RPC. Recalculates market caps, handles burn-adjusted ATH. |
| **Balance Aggregator** | Real-time user balance tracking via Helius WebSocket. Presence-based subscriptions through Ably. |

## Project structure

```
services/
├── stream-gateway/        # gRPC ingestion → Kinesis producer
├── token-processor/       # Token creation events
├── swap-processor/        # Swap parsing, price/volume/fees
├── migration-processor/   # DBC → DAMM v2 migrations
├── supply-sync/           # Periodic supply + market cap refresh
└── balance-aggregator/    # Real-time user balance tracking

infra/
├── lib/
│   └── meteora-stream-stack.ts   # CDK stack (VPC, Kinesis, Firehose, S3, EC2, IAM)
└── cloudwatch-dashboard.json     # CloudWatch dashboard config
```

## Stack

**AWS**: Kinesis Data Streams, Firehose, S3, EC2, CDK, CloudWatch, Secrets Manager
**Data**: Supabase (PostgreSQL), Upstash Redis
**Solana**: Helius Laserstream (gRPC), @solana/web3.js, @coral-xyz/anchor
**Real-time**: Ably (WebSocket pub/sub), Helius WebSocket
**Tooling**: TypeScript, pnpm workspaces, Turborepo, PM2
