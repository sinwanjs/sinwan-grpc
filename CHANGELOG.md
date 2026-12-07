# Changelog

All notable changes to **sinwan-grpc** are documented in this file. The format follows [Keep a Changelog](https://keepachangelog.com/) and sinwan-grpc adheres to [Semantic Versioning](https://semver.org/).

## [1.0.0] — 2026-12-07 — First stable release: production fixes from the agent-docs review; agent docs

The first stable release. Fixes the 16 issues found while writing the agent docs; broken or ignored API is removed, not deprecated. From 1.0.0 on, breaking changes only come with a major version.

### Breaking

- **Requires `sinwan-engine` 4.0.0** (peer `>=4.0.0`, was `>=3.0.0`; tested with 4.0.0).
- **Type augmentation of `Sinwan`**: `app.beforeGRPC(...)` is removed (it never existed at runtime) and `app.grpc(...)` returns `void` (it returned `undefined` while typed as the app).
- **Load balancing**: `resolveLoadBalancingOptions` returns a `grpc.service_config` with `loadBalancingConfig` (grpc-js ignores `grpc.lb_policy_name`); `GRPCLoadBalancingPolicy` is `"pick_first" | "round_robin"` (`grpclb` and `fallbackPolicy` removed: grpc-js does not implement them); `formatLoadBalancingTarget(addresses)` builds `ipv4:a,b` / `ipv6:a,b` and throws for several host names (`dns:///a,b` never resolved; the `policy` argument is gone).
- **Removed options grpc-js ignores**: `GRPCCompressionConfig.minSize`, `GRPCReconnectOptions.enabled` and `minBackoffMs`.
- **`GRPCChannelPool.unaryCall`** encodes protobuf with the new `service` option (`{ proto, package, service }`) and rejects without it (it sent JSON, which protobuf services refused); a closed pool rejects instead of throwing synchronously.
- **`createReflectionService(paths, loaderOptions)`** has no third argument; the version goes to `addReflectionToServer(server, service, { version })` / `listenGRPC({ reflection: { version } })`.

### Fixed

- **Health checks crashed the published package**: `health.proto` was not shipped (`ENOENT … dist/health.proto`). The Health service is built from an embedded descriptor; the `.proto` file is gone.
- **Error messages reached clients in production**: plain errors are sent as `INTERNAL: Internal Server Error` with `NODE_ENV=production` (4xx `statusCode` errors keep their message and map to a gRPC code: 404 → `NOT_FOUND`, 422 → `INVALID_ARGUMENT`, …); `createGRPCError(...)` errors are sent as written. The build keeps `NODE_ENV` a runtime read and fails if the bundle stops reading it.
- **`for await (… of call)` in a bidi handler destroyed the call**, so the client never completed. Bidi and client-stream calls iterate without being destroyed.
- **`autoEnd` ended event-style bidi handlers at once** (`call.on("data", …)` then return): a bidi stream ends when the handler has settled and the client has half-closed.
- **Deadline propagation never saw a deadline** (grpc-js strips `grpc-timeout` from `call.metadata`): the server uses `call.getDeadline()`.
- **`propagation` of the last `listenGRPC` applied to every server**: it applies to its own server.
- **grpc-web proxy**: CORS (`Access-Control-Allow-Origin`, `Expose-Headers` for `grpc-status`/`grpc-message`) on every reply; gRPC message frames passed through (they were framed twice); trailers-only error replies keep their status; request headers (`authorization`, custom keys) forwarded as metadata; `application/grpc-web-text` decoded and encoded; one shared HTTP/2 connection; preflights echo the requested headers.
- **Tracing**: server spans are children of the caller's trace (the context was never extracted, and the client injected nothing without a context manager); listener steps run in the span's context; span names have one slash; a span ends once.
- **The client rejected lower-camel method names** (`"sayHello"`), which the server accepts.
- **Handler typing**: handlers written inline in `methods` get a typed `ctx` (the README's quick start did not compile under `strict`), and typed routes (`grpcUnary<Req, Res>(…)`) are accepted in `methods`.
- **Reflection `version` was ignored**.
- `tsconfig.json` excludes `dist` (stale declarations were type-checked with the sources).

### Added

- **Agent docs** in `agents/` (shipped in the package): one `llms.<file>.txt` per source file plus a rules-first `agents/llms.txt`, every example run against the built package (real servers, sinwan-engine 4.0.0) and type-checked. Each `dist/*.d.ts` names its doc in its first line. `bun run check:agents` (also in CI and `prepublishOnly`, which now also runs the tests) fails when a source file has no doc or a doc misses an export.
- `GRPCChannelPoolOptions.service`; `GRPCCompressionAlgorithm` exported; `listenGRPC({ reflection: { version } })`.

## [0.2.0] — 2026-09-09 — GrpcContext Alignment

Aligns the gRPC router with `sinwan-engine` 3.0 protocol-specific contexts. RPCs now acquire a `GrpcContext` from the runtime pool instead of the removed all-in-one `Context`.

### Changed — Core

- **`GRPCRouter`** (`src/server.ts`) — `runWithContext` calls `runtime.acquireGrpcContext()` (was `acquireContext()`). Handler, hook, and `grpc:call` / `grpc:finish` / `grpc:error` types now take `GrpcContext`.
- **`responseToGRPCError`** — reads `ctx.body` / `ctx.statusCode` from `GrpcContext` (listeners still reject a call with `ctx.json(...)`).

### Changed — Tests

- `__test__/helpers.ts` — re-exports `GrpcContext` instead of `Context`.
- `__test__/server.test.ts` — `grpc:call` listener is typed against `GrpcContext`.

### Changed — Package

- `package.json` — bumped to `0.2.0`; peer and dev dependency on `sinwan-engine` is `>=3.0.0` / `^3.0.1`.
- `README.md` — documents the engine 3.0 requirement.

### Compatibility

- Requires `sinwan-engine` >= 3.0.0 (`GrpcContext` and `acquireGrpcContext()`).
- TypeScript consumers who typed handlers as `Context` must switch to `GrpcContext`.

### Coverage

- `tsc --noEmit` passes with zero errors
- `bun test` passes with 215/215 tests across 14 files
- `src/server.ts` line coverage remains 100%

## [0.1.1] — 2026-08-03 — Thin Adapter (StepEngine Removed)

Removes the `StepEngine` dependency so the gRPC router is a thin adapter over `@grpc/grpc-js` that drives Sinwan's `EventBus` directly. This aligns `sinwan-grpc` with `sinwan-engine` v1.1.0, where `StepEngine` was removed in favor of router-driven event flows.

### Changed — Core

- **`GRPCRouter`** (`src/server.ts`) — RPCs now run through the `grpc:call` `EventBus` event instead of `runtime.engine.run()`. The `runSinwanPipeline` private method was removed; response/stop checks now run inline after `emitCallStart`
- **`GRPCHooks.beforeCall`** JSDoc updated — now documented as running after the `grpc:call` bus event (previously "after the Sinwan StepEngine")
- **Module header comment** (`src/server.ts`) — updated from "runs each RPC through Sinwan's StepEngine and EventBus" to "runs each RPC through Sinwan's EventBus (grpc:call / grpc:finish / grpc:error)"

### Changed — Behavior

- A `grpc:call` listener that calls `ctx.stop()` now produces `grpc.status.PERMISSION_DENIED` with the message "gRPC call stopped by a grpc:call listener." (previously "gRPC call stopped by Sinwan pipeline.")
- A `grpc:call` listener that sets a response still triggers `responseToGRPCError`, preserving the 0.1.0 rejection contract

### Changed — Tests

- `__test__/helpers.ts` — `createTestRuntime()` no longer constructs a `StepEngine`; it now wires an `HTTPRouter` into the `Runtime` (matching `sinwan-engine` v1.1.0's `Runtime` shape). Re-exports drop `StepEngine`
- `__test__/server.test.ts` — the "sinwan pipeline response" integration suite was renamed to "grpc:call listener response" and rewritten to register a `grpc:call` bus listener instead of adding a step. Added a new test verifying that `ctx.stop()` in a `grpc:call` listener yields `PERMISSION_DENIED`

### Changed — Package

- `package.json` — bumped to `0.1.1`; metadata fields (`author`, `licenseFilename`, `bugs`, `homepage`, `repository`, `license`) moved to the top of the file, ahead of `keywords`, for consistency with other Sinwan packages

### Compatibility

- Requires `sinwan-engine` >= 1.1.0 (where `StepEngine` is no longer exported and `Runtime` accepts `httpRouter` instead of `engine`)
- No public API breakage for consumers who did not call `runtime.engine.run()` directly

### Coverage

- `bun test` passes with 215/215 tests across 14 files
- `src/server.ts` line coverage remains 100%

## [0.1.0] — 2026-07-09 — Initial Release

Production-ready gRPC support for Sinwan Engine, built on `@grpc/grpc-js` and `@grpc/proto-loader`. Implements the `GRPCProvider` interface from `sinwan-engine` with a typed gRPC router, client, and 11 feature modules.

### Added — Core

- **`GRPCRouter`** (`src/server.ts`) — Typed gRPC router with service registration, `listen()`, graceful shutdown, per-service and listen-level configuration, hooks (`before`/`after`/`error`), and proto-loader integration
- **`GRPCClient`** (`src/client.ts`) — Typed gRPC client supporting unary, server-streaming, client-streaming, and bidi calls with reconnection, connection state events, and call options
- **`sinwanGRPC` module** (`src/index.ts`) — `SinwanModule` that registers the gRPC provider with `sinwan-engine`, enabling `app.grpc()`, `app.listenGRPC()`, and `app.connectGRPC()`

### Added — Feature Modules

- **Health checks** (`src/health.ts`) — `GRPCHealthChecker` implementing `grpc.health.v1.Health` protocol with per-service status management, `Watch` streaming, and `Shutdown` support. Enabled via `listenGRPC({ health: true })`
- **Interceptors** (`src/interceptors.ts`) — `GRPCServerInterceptor` and `GRPCClientInterceptor` types, `composeServerInterceptors`/`composeClientInterceptors` helpers, `createLoggingInterceptor` and `createMetadataInjectionInterceptor` examples
- **Cancellation** (`src/cancellation.ts`) — `makeAbortablePromise` for augmenting Promises with cancel, `attachAbortSignal` for connecting `AbortSignal` to grpc-js calls, `isCallCancelled` for server-side detection. Integrated into all client streaming methods
- **Compression** (`src/compression.ts`) — `GRPCCompressionConfig` type and `resolveCompressionOptions` mapping `gzip`/`deflate`/`none` to `grpc.compressionAlgorithms`. Merged into server and client channel options
- **Deadline & metadata propagation** (`src/propagation.ts`) — `AsyncLocalStorage`-based context with `runWithPropagationContext`/`getPropagationContext`, `extractDeadlineFromMetadata` parsing `grpc-timeout` header, `createPropagationInterceptor` client interceptor injecting metadata via `start` listener. Server wraps handler execution with propagation context
- **Server reflection** (`src/reflection.ts`) — `createReflectionService` and `addReflectionToServer` integrating `@grpc/reflection` for `grpc.reflection.v1alpha.ServerReflection`. Enabled via `listenGRPC({ reflection: true })`
- **grpc-web proxy** (`src/grpc-web.ts`) — `startGRPCWebProxy` HTTP/1.1 server translating between grpc-web format and native gRPC via HTTP/2, with CORS headers, frame conversion (data + trailer frames), and content-type validation
- **OpenTelemetry tracing** (`src/tracing.ts`) — `createTracingServerInterceptor` and `createTracingClientInterceptor` creating OTel spans with `SpanKind.SERVER`/`CLIENT`, trace context extraction/injection via `api.propagation`, and status attribution on OK/error
- **Load balancing** (`src/load-balancing.ts`) — `GRPCLoadBalancingConfig` type, `resolveLoadBalancingOptions` mapping to `grpc.lb_policy_name` channel option, `formatLoadBalancingTarget` for multi-address `dns:///` targeting. Supports `pick_first`, `round_robin`, `grpclb`
- **TLS certificate rotation** (`src/tls-rotation.ts`) — `readCertData`, `createServerCredentialsFromData`, `createChannelCredentialsFromData`, and `watchCertificates` using `fs.watchFile` polling with debounce for reliable cross-platform file change detection
- **Channel pooling** (`src/channel-pool.ts`) — `GRPCChannelPool` class with `round_robin` and `least_connections` selection strategies, `channelsPerAddress` multiplier, active call tracking, `unaryCall` helper, and `close()` cleanup

### Added — Integration

- `GRPCListenOptions` extended with `health`, `interceptors`, `compression`, `propagation`, and `reflection` options
- `GRPCClientConfig` extended with `interceptors`, `compression`, and `propagation` options
- All feature modules re-exported from `src/index.ts`

### Added — Tests

- **214 tests across 14 test files**, all passing:
  - `server.test.ts` (61 tests) — core router, service registration, streaming, hooks, graceful shutdown, error mapping
  - `client.test.ts` (28 tests) — typed client with unary, streaming, bidi, reconnection, and interceptors
  - `health.test.ts` (21 tests) — `GRPCHealthChecker` with Check, Watch, Shutdown, and integration
  - `propagation.test.ts` (18 tests) — context propagation, deadline extraction, and interceptor
  - `cancellation.test.ts` (17 tests) — abortable promises, abort signal, and call cancellation
  - `channel-pool.test.ts` (17 tests) — channel pool with round-robin, least-connections, and cleanup
  - `interceptors.test.ts` (14 tests) — interceptor composition, logging, and metadata injection
  - `compression.test.ts` (13 tests) — compression option resolution for server and client
  - `load-balancing.test.ts` (13 tests) — LB policy configuration and target formatting
  - `tracing.test.ts` (12 tests) — OTel tracing interceptors for server and client
  - `index.test.ts` (10 tests) — module registration and re-exports
  - `grpc-web.test.ts` (10 tests) — grpc-web proxy with CORS, forwarding, and error handling
  - `reflection.test.ts` (7 tests) — server reflection service and integration
  - `tls-rotation.test.ts` (6 tests) — certificate reading, credentials creation, and file watching

### Coverage

- `tsc --noEmit` passes with zero errors
- `bun test` passes with 214/214 tests across 14 files
