# QWER-Q

A typed, docker-first message queue broker built in Go. Queue mode is the stable center of gravity; stream mode and Raft clustering exist as preview capabilities.

## Reading order

Read before non-trivial changes:

- [docs/contributor-operating-map.md](docs/contributor-operating-map.md) for core vs preview surfaces, TDD work shape, and testing strategy.
- [docs/plans/2026-04-13-product-charter.md](docs/plans/2026-04-13-product-charter.md) for product direction and non-goals.
- [docs/plans/decisions-log.md](docs/plans/decisions-log.md) before changing architecture, protocol, or durability contracts.
- [docs/architecture.md](docs/architecture.md) for runtime responsibilities and queue-mode message flow.
- [docs/plans/2026-05-25-durable-queue-state-contract.md](docs/plans/2026-05-25-durable-queue-state-contract.md) before touching durability, recovery, ack/nack, DLQ, purge, or consumer groups.

## Code philosophy

Minimize code, maximize understanding:

1. Question whether new code is needed before adding it. Change or delete wrong paths first.
2. Keep one purpose per change so it can be challenged and verified.
3. Prefer simple, direct Go over clever abstractions.
4. Preserve queue-mode correctness when preview areas (stream mode, clustering) pull against it.

## Agent conventions

- **Issue tracker**: Linear tracks durable planning (Documents) and executable work (Issues/Subissues). See [docs/agents/issue-tracker.md](docs/agents/issue-tracker.md).
- **Triage labels**: Map canonical labels to `needs-triage`, `needs-info`, `AFK`, `HITL`, and `wontfix`. See [docs/agents/triage-labels.md](docs/agents/triage-labels.md).
- **Domain vocabulary**: Keep terminology aligned with [docs/agents/domain.md](docs/agents/domain.md) and the decision log.

## Documentation rules

Record material decisions and rationale in [docs/plans/decisions-log.md](docs/plans/decisions-log.md). Add dated investigation notes under `docs/plans/YYYY-MM-DD-<topic>.md` when running optimization loops or diagnosing non-obvious behavior. For release-facing performance numbers, follow [docs/benchmarks/CLAIMS-POLICY.md](docs/benchmarks/CLAIMS-POLICY.md) and state durability mode and environment.

## Current capabilities

- Binary protobuf wire protocol over TCP (`:9876`)
- Embedded BadgerDB persistence with configurable `--sync-interval` (default `100ms`, `0` = every write) and `--batch-interval` (default `0` = off)
- Protobuf schema validation with `permissive` (default) and `strict` modes
- At-least-once delivery, visibility timeouts, retries, DLQ move (non-atomic; see known gaps in the durable queue state contract), durable DLQ retry/purge, and queue purge
- Consumer groups (runtime coordination per DEC-035), ordering keys, idempotency keys, and request/reply (`CALL`)
- Token authentication (`--auth-token` / `QWERQ_AUTH_TOKEN`) on TCP connections
- HTTP server (`:9877`) serving Prometheus metrics, `/health`, REST API, WebSocket stats, and embedded dashboard
- Go client (`pkg/client`), TypeScript client (`clients/typescript`), separate benchmark module (`bench/`), and Starlight docs site (`docs-site/`)
- Preview: stream mode and Raft clustering (`--cluster-*`)

## Terminology

- **Queue**: Named destination for messages (deleted after ack in queue mode)
- **Producer**: Publishes messages to a queue
- **Consumer**: Subscribes to a queue and receives messages
- **Ack / Nack**: Consumer confirms or rejects processed messages
- **Schema**: Protobuf message contract registered for a queue
