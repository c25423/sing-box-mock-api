# Scenarios, CLI & Mock Control API (sing-box 1.15)

## Goal

Make the mock server effortless to operate for both **manual dashboard development** and **automated E2E tests** (such as Playwright), providing predictable startup options, curated scenarios, custom fixtures, instant state resets, on-demand event injection, and per-RPC fault injection.

---

## 1. CLI Interface

The executable SHOULD provide a clean, self-documenting CLI with sensible defaults so a developer can start it with zero flags:

| Flag | Default | Purpose |
|---|---|---|
| `--listen <addr>` | `127.0.0.1:9091` | Listen address and port |
| `--secret <token>` | `""` (none) | Optional sing-box API Bearer secret |
| `--scenario <name>` | `full` | Initial built-in scenario (`full`, `minimal`, `auth-challenges`, `degraded`, `empty`) |
| `--fixture <path>` | `""` | Optional JSON fixture file overriding/seeding scenario state |
| `--seed <int>` | fixed default (e.g., `1`) | PRNG seed for reproducible initial data and simulation |
| `--static` | `false` | Freeze background simulation timers (deterministic mode for E2E tests) |
| `--fast-tests` | `false` | Accelerate Network Quality, STUN, URLTest, and Ping timings for fast CI runs |
| `--version-string <str>` | `"1.15.0-mock"` | Reported `Version.version` string (`apiVersion` remains `5`) |
| `--dashboard-dir <path>` | `""` | Optional local static directory served at `/dashboard/` |
| `--tls-self-signed` | `false` | Enable HTTPS/WSS with an auto-generated self-signed certificate for `localhost`/`127.0.0.1` |
| `--tls-cert <path>` / `--tls-key <path>` | `""` | Enable HTTPS/WSS with explicit certificate and key files |
| `--cors-origin <list>` | `*` | Allowed CORS origins |
| `--no-mock-control` | `false` | Completely disable `/_mock/*` endpoints |
| `--allow-remote-mock-control` | `false` | Allow `/_mock/*` when listening on a non-loopback address |
| `--mock-secret <token>` | `""` | Optional separate Bearer secret specifically for `/_mock/*` |

---

## 2. Built-in Scenarios

| Scenario | Intended Use Case | Initial State Summary |
|---|---|---|
| `full` *(default)* | General dashboard development & full-feature walkthroughs | Nested groups (`selector` + `urltest`), diverse lowercase 1.15 wire outbound types (including `"masque-client"`, `"tailcat"`, `"ikev2-client"`) + timed-out node, active + closed connections, multi-level logs (with ANSI samples), normal + impending deprecation warnings (`http(s)://` links, e.g., `tun.stack`), 2 Tailscale endpoints (`Running` with `keyAuth: false`, rich peers/OpenSSH keys, `waitingFileCount > 0`, `unreadFileCount > 0` + `NeedsLogin` with `http(s)://` `authURL`), connected OpenConnect, OpenVPN, and IKEv2 endpoints, plus both dynamic (`readOnly: false`) and static (`readOnly: true`) USB/IP servers. |
| `minimal` | Testing conditional navigation & minimal sing-box configs | Only core groups, outbounds, Clash modes, connections, and logs. Zero Tailscale, OpenConnect, OpenVPN, IKEv2, USB/IP endpoints, and zero deprecation warnings. |
| `auth-challenges` | Testing all authentication & onboarding flows | 3 Tailscale endpoints (`NeedsLogin` with active `http(s)://` `authURL`, `NeedsLogin` with `authURL: ""` and `keyAuth: false` to trigger 1.15's status-card Reauthenticate button, and `NeedsMachineAuth`), OpenConnect form (unique `submissionKey`s) + browser SSO challenges active, OpenVPN `credentials` + `open-url` challenges active (`deadline: 0` in `--static` mode), auth notification active. |
| `degraded` | Testing error states, alerts, and recovery UX | Impending deprecation warnings, failing/error OpenConnect, OpenVPN, and IKEv2 tunnels (with `lastError`), offline & key-expired Tailscale peers, unreachable/0ms URLTest nodes, error log entries, error notification. |
| `empty` | Testing empty states & first-load placeholders | Started service with zero groups, zero outbounds, zero connections, empty logs, zero warnings, zero Tailscale/VPN/IKEv2/USB-IP endpoints. |

### Custom Fixtures (`--fixture <path>`)
- Accepts a human-readable JSON file defining or overriding scenario entities (groups, outbounds, connections, Tailscale endpoints/peers/Taildrop files, OpenConnect/OpenVPN/IKEv2 endpoints, USB/IP servers, deprecation warnings, Clash modes).
- Invalid fixture files MUST fail fast on startup (or return `400 Bad Request` on `/_mock/reset`) with a clear validation error message.

---

## 3. Mock Control & Fault-Injection API (`/_mock/*`)

### Security & Guardrails
- Mounted on the same listener under `/_mock/*` (before `/dashboard/` fallback) so test suites need only one port.
- **Bypasses the sing-box `--secret`** so test harnesses can test invalid/missing dashboard credentials while still resetting state, probing readiness (`GET /_mock/state`), or injecting events.
- **Loopback guardrail**: Enabled automatically ONLY when bound to a loopback address (`127.0.0.1`, `::1`, `localhost`). If bound to a non-loopback address (e.g., `0.0.0.0`), `/_mock/*` MUST be disabled by default unless `--allow-remote-mock-control` or `--mock-secret` is explicitly provided.

### Control Endpoints (JSON over HTTP)

| Endpoint | Purpose & Behavior |
|---|---|
| `GET /_mock/state` | Returns a human-readable JSON summary of current mock configuration, active scenario, simulation status (`live`/`static`), active faults, and high-level entity counts. Also serves as an unauthenticated localhost readiness probe for CI when `--secret` is enabled. |
| `POST /_mock/reset` | Synchronously and atomically resets all state. Optional body: `{ "scenario": "...", "seed": 42, "static": true, "fixture": { ... } }`. Pushes updated snapshots (and `reset: true` for logs/connections) to all connected subscribers. |
| `POST /_mock/simulation` | Controls simulation loop: `{ "action": "pause" | "resume" | "step", "ticks": 1 }`. Enables deterministic tick advancement in `--static` mode. |
| `POST /_mock/config` | Dynamically toggles runtime server settings without restart: `{ "secret": "...", "trafficAvailable": true, "connectionTrackingAvailable": true, "fastTests": true }`. |
| `POST /_mock/service-status` | Transitions `ServiceStatus`: `{ "status": "STARTED" | "STARTING" | "STOPPING" | "IDLE" | "FATAL", "errorMessage": "..." }`. |
| `POST /_mock/events/log` | Appends a custom log entry (`{ "level": "WARN", "message": "..." }`). |
| `POST /_mock/events/notification` | Emits a `Notification` send or cancel event on `SubscribeNotifications`. |
| `POST /_mock/events/connection` | Opens, updates, or closes a specific mock connection. |
| `POST /_mock/events/tailscale/{tag}/state` | Transitions a Tailscale endpoint's `backendState` (e.g., complete login `NeedsLogin` → `Running` clearing `authURL`, trigger `NeedsMachineAuth`, toggle peer online/offline). |
| `POST /_mock/events/taildrop/{tag}/incoming` | Starts a simulated incoming Taildrop file transfer (incrementing `receivedBytes` over time until completion or `CancelTaildropReceiving`, with `typeID: 11` notification). |
| `POST /_mock/events/openconnect/{tag}/challenge` | Triggers an OpenConnect form or browser SSO auth challenge (`state: "auth-pending"`, fresh `challengeID`). |
| `POST /_mock/events/openvpn/{tag}/challenge` | Triggers an OpenVPN challenge (`credentials`, `secret`, `message`, or `open-url`; `state: "auth-pending"`, fresh `challengeID`). |
| `POST /_mock/events/ikev2/{tag}/state` | Transitions an IKEv2 endpoint's state (`"connecting"`, `"connected"`, or `"error"` with `error`/`lastError` and optional `tunnelInfo`). |
| `GET /_mock/faults` | Lists currently active RPC fault rules. |
| `POST /_mock/faults` | Adds/replaces a per-RPC fault rule: `{ "method": "SelectOutbound" | "*", "code": "UNAVAILABLE" | "DEADLINE_EXCEEDED" | "PERMISSION_DENIED" | "...", "message": "...", "delayMs": 1500, "count": 1 }` (`count: 0` = persistent until cleared). Applies uniformly across native gRPC, gRPC-Web, and WebSocket transports. |
| `DELETE /_mock/faults` | Clears all active fault rules (or a single rule when `?method=<name>` is passed). |

### HTTP Response & Error Conventions (`/_mock/*`)
- All JSON control endpoints return `Content-Type: application/json`:
  - `200 OK` on success (returning updated summary/state JSON or `{ "ok": true }`).
  - `400 Bad Request` with `{ "error": "<reason>" }` on malformed JSON, unknown scenario name, or invalid fixture/parameter values.
  - `401 Unauthorized` with `{ "error": "unauthorized" }` when `--mock-secret` is configured and `Authorization: Bearer <mock-secret>` is missing or invalid.
  - `404 Not Found` with `{ "error": "<reason>" }` when a referenced tag/entity (e.g., `{tag}`) does not exist or when `/_mock/*` is disabled.

### Optional Built-in Control Panel (`GET /_mock/`)
- When `/_mock/*` is enabled, `GET /_mock/` SHOULD serve a lightweight, self-contained HTML control page (zero external CDN dependencies) that calls the JSON endpoints above—letting a developer keep a side browser tab open to switch scenarios, pause/step traffic, trigger VPN/IKEv2 events or incoming Taildrop transfers, and inject RPC errors with one click.

---

## 4. Typical Usage Flows

### Manual Dashboard Development
1. Start the mock server: `sing-box-mock-api --scenario full`
2. Point your local dashboard dev server at `http://127.0.0.1:9091`.
3. Open `http://127.0.0.1:9091/_mock/` in a second tab to trigger edge cases (e.g., Tailscale logout/reauthenticate, incoming Taildrop file, OpenConnect form challenge, IKEv2 error, `FATAL` service status, or slow/failing RPCs) while watching your UI react live.

### Automated E2E Testing (e.g., Playwright)
1. Start the mock server once in CI: `sing-box-mock-api --static --fast-tests --seed 42`
2. Wait for `GET http://127.0.0.1:9091/_mock/state` to return `200 OK`.
3. In each test's `beforeEach`, call `POST http://127.0.0.1:9091/_mock/reset` with the desired scenario (e.g., `auth-challenges` or `minimal`).
4. Use `POST /_mock/faults` to assert error-handling and retry UI, or `POST /_mock/simulation` (`step`) to assert deterministic traffic/connection updates.

---

## Verification Criteria

- Starting with zero flags listens on `127.0.0.1:9091` with scenario `full` and passes `GET /_mock/state` and gRPC health checks immediately.
- Every built-in scenario (`full`, `minimal`, `auth-challenges`, `degraded`, `empty`) starts cleanly and produces its documented initial state.
- `POST /_mock/reset` resets state synchronously and updates already-connected stream subscribers without dropping their streams.
- Binding to `0.0.0.0:9091` disables `/_mock/*` by default unless `--allow-remote-mock-control` or `--mock-secret` is set.
- `POST /_mock/faults` injects artificial delay and gRPC error codes identically across native gRPC, gRPC-Web, and WebSocket transports, and respects `count` auto-expiration.
