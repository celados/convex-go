# AGENTS.md

## Standing Orders

- Keep `internal/sync` as a pure, synchronous state machine: zero I/O, zero goroutines, zero `time.Now()` or timers, zero `math/rand` side effects. All I/O, timers, auth-fetcher goroutines, and delivery mailboxes belong at the outer edge (`convex` root package and `internal/transport`).
- Never encode or decode Convex wire frames or `Value` payloads with plain `encoding/json` struct/map defaults alone: `Int64` (`$integer`), `Bytes` (`$bytes`), special `Float64` (`$float` for `-0.0`, `NaN`, `+Inf`, `-Inf`), 3-state `errorData`, little-endian base64 `u64` timestamps, `Transition.serverTs` (`int64`), and Admin `acting_as` have strict wire rules.
- Keep the central `Client` `loop` goroutine non-blocking at all times: never perform WebSocket reads/writes, call user `AuthFetcher` callbacks, or block on subscriber channels inside `loop`.
- Never hand-write dependency versions in `go.mod`; always use `go get <pkg>`.
- Keep runtime third-party dependencies minimal: only `github.com/coder/websocket` is permitted as an external runtime dependency (generate UUIDv4 with stdlib `crypto/rand`).
- Redact all authentication credentials (`AuthToken` `String()`, `GoString()`, `LogValue()`, returned errors, and `slog` records); only raw WebSocket wire frames over TLS may contain credentials.
- Do not write Markdown tables in `AGENTS.md` or `docs/*.md` (use flat lists or fenced code blocks); all files under `docs/` must start with valid OKF YAML frontmatter.

## Verification Gates

Run all three gates before claiming any code or documentation task done:

- `go test -race -count=1 ./...`
- `go vet ./...`
- `golangci-lint run`

## Documentation Routing

- Changing wire messages, `Value` codec, timestamps, UDF paths, auth tokens, or `sync.Core` state transitions → [Protocol Specification](docs/protocol-spec.md)：exact wire field names (`acting_as`, `serverTs` int64 vs base64 LE timestamps), 3-state `errorData`, total `Float64` equality, and `RebuildForReconnect` ordering invariants
- Changing goroutines, channels, `writePump` handoff, `connID`/`authGen` isolation, coalescing mailboxes, cancellation, or public Go API → [Concurrency & Architecture Specification](docs/concurrency-spec.md)：non-blocking outbox handoff, `attempted` atomic tracking for at-most-once `Action`, and `Client.Close()` shutdown guarantees
- Adding tests, fault injection, fuzz targets, `synctest` cases, or `-race` stress tests → [Testing & Verification Specification](docs/testing-spec.md)：5-layer test matrix (L1 golden + fuzz, L2 property tests, L3 `synctest`, L4 real-WS chaos stress, L5 live smoke)
- Tracking implementation milestones and reviewable design decisions → [Implementation Plan](docs/implementation-plan.md)：6-phase delivery roadmap and explicit intentional divergences from upstream
- Cross-checking upstream sync protocol behavior → reference `get-convex/convex-rs` (local snapshot `/Users/dio/workspace/.scratch/convex-rs` at `0.11.1`) and sibling Elixir client `../convex-elixir` (`projects/libs/convex-elixir`)
