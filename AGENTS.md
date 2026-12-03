# AGENTS.md

## Standing Orders

- Keep `internal/sync` as a pure, synchronous reducer + state machine (`Session` + `Core`) owning `connPhase` (`PhaseDialing`, `PhaseHandshaking`, `PhaseConnected`, `PhaseDraining`, `PhaseBackoff`, `PhaseClosed`), orthogonal `authResolution` (`AuthResolved`, `AuthResolving`, `AuthRetrying`), single ordered outbound queue, `authFence`, `authEpoch`, `syncBarrier`, and `backoff` decisions: zero I/O, zero goroutines, zero `time.Now()` or timers, zero implicit randomness. All I/O, timers, auth-fetcher goroutines, and delivery mailboxes belong at the outer edge (`convex` root package and `internal/transport`).
- Keep the central `Client` `loop` goroutine non-blocking and thin: never perform WebSocket reads/writes, call user `AuthFetcher` callbacks, wait on `internalWG`, or block on subscriber channels inside `loop`.
- Enforce the hard send invariant: every non-`loop` goroutine (`dialAndReadPump`, `writePump`, `authFetcher`) sending into `loop`'s FIFO `events` channel MUST `select` on `<-c.loopDone`, and `Client.Close()` MUST cancel `rootCtx`, wait `<-c.loopDone`, then call `internalWG.Wait()`. Never add user `AuthFetcher` goroutines to `internalWG`.
- Enforce `connID` & `writeCh` discipline: allocate `connID` at dial spawn (never at drain completion), hand frames over unbuffered `writeCh` (setting sticky `everAttempted = true` at handoff), and call `OnDisconnect` / `EffCloseStaleConn` cleanly when dialing fails, times out, or drains.
- Never encode or decode Convex wire frames or `Value` payloads with plain `encoding/json` struct/map defaults alone: `Int64` (`$integer`), `Bytes` (`$bytes`), special `Float64` (`$float` for `-0.0`, `NaN`, `+Inf`, `-Inf`), 3-state `errorData`, little-endian base64 `u64` timestamps, `Transition.serverTs` (`int64`), and Admin `acting_as` have strict wire rules.
- Enforce transport limits and contexts: `internal/transport` MUST call `conn.SetReadLimit(cfg.MaxMessageBytes)` (default `64 << 20`) right after dial, and `ReadMessage`/`WriteMessage` MUST ONLY receive `connCtx` (never per-frame timeout contexts).
- Never hand-write dependency versions in `go.mod`; always use `go get <pkg>`.
- Keep runtime third-party dependencies minimal: only `github.com/coder/websocket` is permitted as an external runtime dependency (generate UUIDv4 with stdlib `crypto/rand`).
- Redact all authentication credentials: never log or format `AuthFetcher` error strings (`err.Error()`) or panic values (log only fixed diagnostics and error type `%T`); `AuthToken`, `Authenticate`, `ClientMessage`, and `outboundFrame` MUST implement credential-redacting `String()`, `GoString()`, and `slog.LogValuer`. Only raw TLS WebSocket payloads may contain credentials.
- Do not write Markdown tables in `AGENTS.md` or `docs/*.md` (use flat lists or fenced code blocks); all files under `docs/` must start with valid OKF YAML frontmatter.

## Verification Gates

Run all three gates before claiming any code or documentation task done:

- `go test -race -count=1 ./...`
- `go vet ./...`
- `golangci-lint run`

## Documentation Routing

- Changing wire messages, `Value` codec, timestamps, UDF paths, auth tokens, `authEpoch`, `authFence`, `syncBarrier`, sticky `everAttempted`, or `sync.Session`/`Core` transitions → [Protocol Specification](docs/protocol-spec.md)：exact wire field names (`acting_as`, `serverTs` int64 vs base64 LE timestamps), 3-state `errorData`, `Float64bits` total equality, and `OnDisconnect`/`Replay` ordering invariants
- Changing goroutines, single FIFO `events` channel, unbuffered `writeCh` handoff, `connID` at spawn, orthogonal `authResolution`, coalescing mailboxes, cancellation, timeouts, or public Go API → [Concurrency & Architecture Specification](docs/concurrency-spec.md)：pure `Session` effect runner, non-blocking `Close()`, `FunctionResult` separation, and complete `(phase × event)` transition matrix
- Adding tests, fault injection, fuzzers, `synctest` cases, or `-race` stress tests → [Testing & Verification Specification](docs/testing-spec.md)：5-layer test matrix (L1 golden + fuzz, L2 reducer property tests, L3 `synctest` boundaries + `IgnoreCtxBlockedWrite` + late-dial test, L4 protocol-validating `FakeConvexServer` + deterministic-seed chaos stress, L5 live smoke)
- Tracking implementation milestones and design decisions → [Implementation Plan](docs/implementation-plan.md)：6-phase delivery roadmap and adjudicated v0.3 baseline
- Reviewing prior audit findings & v0.3 closure → [Spec Review Sidecar](docs/spec.review.md)
- Cross-checking upstream protocol behavior → reference `get-convex/convex-rs` (local snapshot `/Users/dio/workspace/.scratch/convex-rs`, version `0.11.1`) and sibling Elixir client `../convex-elixir` (`projects/libs/convex-elixir`)
