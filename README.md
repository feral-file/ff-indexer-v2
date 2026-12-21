# FF-Indexer v2

> [!WARNING]
> **Archived: no longer maintained.** Feral File turned off its FF-Indexer v2
> deployment on 2026-12-15 and archived this repository on 2026-12-21.
> There will be no further releases, bug fixes, or security fixes, and issues
> and pull requests are closed to new activity.
>
> - The public endpoints (`indexer-v2.feralfile.com`, `indexer.feralfile.com`)
>   are offline.
> - Feral File clients now read token and ownership data from
>   [Raster](https://raster.art) instead.
> - The code stays available under the MPL-2.0 license for reference and for
>   anyone who wants to fork it. Everything below describes the project as it
>   was when it was last maintained.

[![Tests](https://github.com/feral-file/ff-indexer-v2/actions/workflows/test.yaml/badge.svg)](https://github.com/feral-file/ff-indexer-v2/actions/workflows/test.yaml)
[![Lint](https://github.com/feral-file/ff-indexer-v2/actions/workflows/lint.yaml/badge.svg)](https://github.com/feral-file/ff-indexer-v2/actions/workflows/lint.yaml)
[![codecov](https://codecov.io/github/feral-file/ff-indexer-v2/graph/badge.svg?token=8S74fEIBNs)](https://codecov.io/github/feral-file/ff-indexer-v2)

A comprehensive NFT indexing system that tracks, processes, and provides access to NFT data across Ethereum and Tezos blockchains.

## Purpose

FF-Indexer v2 is a production-ready indexing service designed to capture and index NFT data from multiple blockchain networks. It supports:

- **Ethereum**: ERC-721 and ERC-1155 tokens, plus **legacy pre-EIP-721 contracts** configured through the contract adapter registry (for example CryptoPunks on mainnet)
- **Tezos**: FA2 tokens
- **Real-time indexing** of blockchain events (mints, transfers, burns, metadata updates)
- **Metadata resolution** from IPFS, Arweave, ONCHFS, and HTTP sources
- **Metadata enrichment** from vendor APIs (Art Blocks, Foundation, SuperRare, Feral File, Objkt, OpenSea); fxhash enrichment stored before fxhash closed is kept and served, never refreshed
- **Media processing** with Cloudflare Images; **Cloudflare Stream (video)** only when `video_processing_enabled` / `FF_INDEXER_VIDEO_PROCESSING_ENABLED` is set (default off)
- **Provenance tracking** with full blockchain event history
- **Owner-based indexing** for wallet-based queries

The system is built with reliability and operational clarity in mind, using a PostgreSQL-backed `jobs` queue for background work and the same database for all durable state, while chain ingestion runs in-process.

## Quick Start

### Docker Compose (Recommended)

The easiest way to run the full stack:

```bash
# Clone the repository
git clone https://github.com/feral-file/ff-indexer-v2.git
cd ff-indexer-v2

# Setup environment files
make setup

# Configure your settings (choose one or both):
# Option 1: Edit config/.env.local with your credentials
# Option 2: Copy the sample config and customize
#   cp cmd/ff-indexer/config.yaml.sample config/config.yaml

# Build and start all services
make quickstart
```

**Configuration**: The system supports both YAML config files and environment variables. Environment variables (with `FF_INDEXER_` prefix) override config file values. See [DEVELOPMENT.md](DEVELOPMENT.md) for details.

This will start:
- **PostgreSQL** (port 5432) — application data and the **`jobs` table** (durable work queue; no separate orchestrator)
- **ff-indexer** — one container that runs the HTTP API, chain ingestion, job workers for `token_index` (and `media_index` when built with CGO and enabled), the media health sweeper, and the moderation verdict sweeper

The API will be available at `http://localhost:8081`

### Local Development

For local development, you can run infrastructure in Docker and the application locally:

```bash
# Start only infrastructure (PostgreSQL, etc.)
make dev

# Run the binary (CGO optional; without CGO the media worker is disabled)
go run ./cmd/ff-indexer -config config/config.yaml
```

- Lightweight mode: `CGO_ENABLED=0`, media worker stub only.
- Full media mode: `CGO_ENABLED=1`, `FF_INDEXER_MEDIA_ENABLED=true`, and Cloudflare credentials (`account_id`, `api_token`). Images and SVG are ingested to Cloudflare Images as before. **`video/*` URLs are not sent to Cloudflare Stream unless** `FF_INDEXER_VIDEO_PROCESSING_ENABLED=true` (or `video_processing_enabled: true` in YAML); when that flag is off (default), videos are skipped (no Stream API usage, no `media_assets` row for those jobs).

See [DEVELOPMENT.md](DEVELOPMENT.md) for detailed local development setup.

## Documentation

- **[Agent Guide](AGENTS.md)** - Repository workflow, canonical verification, and PR/review contract for agents and contributors
- **[Architecture](docs/architecture.md)** - System design, components, and data flow diagrams
- **[Indexing flows](docs/indexing_flows.md)** - How chain events, address sweeps, token indexing, and metadata/media pipelines connect
- **[Address scan sessions](docs/address_scan_sessions.md)** - Checkpointed Ethereum owner discovery: window-major scan, staged logs, persisted token list, quota-paced indexing
- **[Ethereum contract adapters](docs/ethereum_contract_adapters.md)** - Legacy and configured pre-ERC-721/1155 contracts (`contracts.json`, `GenericAdapter`, provenance modes)
- **[Artist & DID resolution](docs/artist_did_resolution.md)** - How artist names and `did:pkh` identifiers are derived (on-chain JSON vs vendor enrichment)
- **[Token Moderation](docs/token_moderation.md)** - Vendor-moderated spam filtering: verdict model, sweeper scheduling, read-path filtering
- **[Database Schema](docs/schema.md)** - Complete database schema and migration notes
- **[Development Guide](DEVELOPMENT.md)** - Local development setup, seed data, and scripts
- **[Cloudflare log streaming](docs/cloudflare_log_streaming.md)** - stdout plus the shared authenticated application-log Stream
- **[Contributing Guide](CONTRIBUTING.md)** - Setup, linting, testing, and PR process
- **[Roadmap](roadmap.md)** - Planned features and future improvements

## Components

All of the following run inside the **`ff-indexer`** process (goroutines) by default:

- **Chain ingestion** - Ethereum and Tezos event subscriptions (TzKT for Tezos), ordered in-memory block buffers, monotonic durable cursors, and job enqueue at flush boundaries
- **Worker core** — polls the `token_index` job queue
- **Worker media** — polls the `media_index` job queue (requires CGO / full Docker image and is disabled by default unless `FF_INDEXER_MEDIA_ENABLED=true`). Video upload to Stream is further gated by `FF_INDEXER_VIDEO_PROCESSING_ENABLED` (default `false`); see [DEVELOPMENT.md](DEVELOPMENT.md).
- **API server** — REST and GraphQL
- **Sweeper (media)** — Media URL health checks
- **Sweeper (moderation)** — Re-checks OpenSea/objkt moderation verdicts on a per-row schedule so late takedowns and appealed reversals converge; see [Token Moderation](docs/token_moderation.md)

Application logs always go to stdout. Deployments can also batch the same
structured records to the shared authenticated Cloudflare Pipeline Stream; see
[Cloudflare application-log streaming](docs/cloudflare_log_streaming.md).

## Job queue

Async work is stored in PostgreSQL in the **`jobs`** table (see [`docs/schema.md`](docs/schema.md)). Workers **claim** rows in transactions using **`SELECT … FOR UPDATE SKIP LOCKED`** so concurrent claimers do not block on each other’s locks. A **per-queue advisory lock** limits the default deployment to a single active poller per queue name. **v1 does not automatically retry** failed jobs: a handler error leaves the row in **`failed`** with **`last_error`**; operators re-enqueue or fix upstreams as needed. Operational guidance and example SQL are in [DEVELOPMENT.md](DEVELOPMENT.md#job-queue-manual-checks).

## Requirements

- Go 1.25.0+
- Docker and Docker Compose
- PostgreSQL 18+
- Access to Ethereum RPC endpoints (optionally a [ff-eth-logs](https://github.com/feral-file/ff-eth-logs) warehouse for historical `eth_getLogs`, see `docs/architecture.md`)

## License

See [LICENSE](LICENSE) for details.
