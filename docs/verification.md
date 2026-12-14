# Verification & Acceptance Specification (sing-box 1.14)

## Goal

Define concrete, implementation-agnostic verification criteria so any builder can prove—automatically and reproducibly—that the mock API achieves full **sing-box 1.14 (`apiVersion: 4`)** wire compatibility, behavioral coherence, and E2E testing reliability with both the official CLI and official web dashboard.

---

## 1. Real-Client Wire Conformance Tests

Because the mock API's primary promise is drop-in compatibility with real sing-box 1.14 clients, verification MUST exercise **all three RPC transports** using real clients or protocol-accurate test harnesses:

1. **Native gRPC (HTTP/2 `h2c` and TLS `h2`) via real `sing-box api` CLI (1.14)**
   - Run the real `sing-box` 1.14 CLI (`../refs/sing-box/stable`) against the mock server (`--url http://127.0.0.1:<port>`) across subcommands:
     - `version` (confirms `apiVersion: 4`)
     - `status`, `logs`, `outbounds`
     - `mode list`, `mode set`
     - `group list`, `group show`, `group select`, `group urltest`
     - `connection list`, `connection close`
     - `networkquality`, `stun`
     - `tailscale status`, `tailscale peer list`, `tailscale exit-node set/clear`, `tailscale ping`, `tailscale certificate list/export`, `tailscale logout`, `tailscale ssh`, `tailscale taildrop list/get/send/delete`
     - `openconnect status/auth/cancel`, `openvpn status/auth/cancel`
     - `usbip status` *(note: `usbip device list` queries local OS USB hardware, not the API)*
   - Confirm gRPC Server Reflection exposes **exactly the 42 RPCs** of sing-box 1.14 (and does NOT expose 1.15-only RPCs like `SubscribeIKEv2Status` or `TailscaleReauthenticate`, nor `daemon.ManagedService`).
   - Confirm `grpc.health.v1.Health` reports `SERVING` for `daemon.StartedService`.

2. **gRPC-Web HTTP POST (`application/grpc-web+proto`, `application/grpc-web`, and `application/grpc-web-text`)**
   - Verify unary RPCs (e.g., `GetVersion`, `GetClashModeStatus`, `SelectOutbound`).
   - Verify server-streaming RPCs (e.g., `SubscribeServiceStatus` immediate reachability probe + abort, `SubscribeStatus`, `SubscribeGroups`, `SubscribeTailscaleStatus`) deliver incremental frames without buffering until close.
   - Verify error / trailers-only responses (e.g., `UNAUTHENTICATED`, `NOT_FOUND`, injected faults) return valid gRPC-Web trailer frames (`grpc-status`, `grpc-message`).
   - Verify CORS preflight (`OPTIONS`) allows `Accept-Language` and exposes `Grpc-Status`, `Grpc-Message`, and `Grpc-Status-Details-Bin`.

3. **gRPC-Web over WebSocket (`Sec-WebSocket-Protocol: grpc-websockets`)**
   - Verify bidirectional streaming RPCs work end-to-end over WebSocket framing (6-byte client data frames, initial response headers, and `grpc-status: 0` trailer frame before close):
     - `StartTailscaleSSHSession`: metadata header frame → `start` → banner + ready → command input + resize → streaming command + Ctrl+C → `exit` → trailer frame + clean close.
     - `SendTaildropFiles`: verify **both** (a) dashboard-style flow (`start` → `chunk`s → `fileDone` → server emits final `fileCompleted: true` progress + `grpc-status: 0` trailer and closes **without** client sending `0x01`), and (b) explicit `0x01` half-close handling.
     - `ProvideUSBDevices`: `attach { serverTag, descriptor }` → `ready { deviceId, busId }` (confirming `busId` matches `SubscribeUSBIPServerStatus`) → `detach { deviceId }` → clean close.

4. **Real Official Dashboard Verification (`../refs/sing-box-dashboard/main`)**
   - Connect `sing-box-dashboard` (`main` branch, either via its dev server cross-origin or built static assets via `--dashboard-dir`) to the mock server and verify:
     - Setup screen reachability check (`SubscribeServiceStatus`) turns online and connects cleanly (including with `--secret` and auto-URL detection under `/dashboard/`).
     - Switching dashboard language (`zh-Hans`, `zh-Hant`, `ru`, `fa`, `en`) sends `Accept-Language` and renders localized `stateText` and `DeprecatedWarning.message`.
     - All views operate without console/transport errors: Overview (status, traffic, Clash Mode, uptime, deprecation modal), Groups (expand/collapse, select outbound, URLTest), Connections (Active/Closed tabs, reversed chain display, close single/all, `connectionTrackingAvailable: false` hint), Logs (ANSI colors, level filter, Clear Logs), Tools (Network Quality phases & accuracy, STUN NAT mapping/filtering badges, Tailscale peers/exit-node/ping/logout/SSH terminal, Taildrop inbox/download/upload/delete/cancel, OpenConnect form auth + retry, OpenVPN credentials/open-url + retry, USB/IP server & device details).

---

## 2. Behavioral & Coherence Test Matrix

Automated tests MUST verify every invariant below:

| Category | Required Assertions |
|---|---|
| **Auth & Security** | When `--secret` is set, unauthenticated calls fail with `UNAUTHENTICATED` across **all gRPC services** (`StartedService`, `Health`, Reflection) on all 3 transports; valid `Bearer <secret>` succeeds; `/_mock/*` (including `GET /_mock/state`) bypasses `--secret` on loopback and is disabled on non-loopback by default. |
| **Localization** | `accept-language: zh-Hans`, `zh-Hant`, `zh-CN`, `zh-TW`, `ru`, `fa` return localized `stateText` (Tailscale/OpenConnect/OpenVPN) and `DeprecatedWarning.message`; unknown locales fall back to English. |
| **Timestamp & Interval Units** | `startedAt`, `createdAt`, `closedAt` are Unix **ms**; `urlTestTime`, `keyExpiry`, `lastSeen`, `modifiedAt`, `connectedSince`, `deadline` are Unix **seconds**; `interval` is **nanoseconds** (defaulting to `1s` when `<= 0`). |
| **Core Coherence** | `Status` connection counts & traffic totals match `SubscribeConnections`; `CONNECTION_EVENT_UPDATE` emits delta-only updates plus idle zero-delta flush; `Connection.chainList` is leaf-first; wire `type` strings are lowercase; `CloseConnection` / `CloseAllConnections` emit `CLOSED` and decrement counts; `SelectOutbound`, `SetGroupExpand`, and `URLTest` broadcast updated `Groups` / `Outbounds`; `ClearLogs` broadcasts `reset: true`; `GetDeprecatedWarnings` is repeatable. |
| **Tailscale & Taildrop** | Exit-node set/clear updates status stream; `TailscaleLogout` transitions to `NeedsLogin` with `http(s)://` `authURL` + emits `typeID: 10` notification; transitioning to `Running` clears `authURL`; `StartTailscalePing` upgrades DERP → direct; `GetTailscaleCertificate` returns valid X.509 PEM matching `domain`; Taildrop delete/mark-read/cancel stay synced with `TailscaleEndpointStatus` counters; `DownloadTaildropFile` sends initial `{ size }` chunk + exact matching bytes; `SendTaildropFiles` closes cleanly after final `fileDone`. |
| **VPNs & USB/IP** | OpenConnect form (`submissionKey`, multi-step, fresh `challenge.id` on retry) & browser SSO transitions work; OpenVPN challenges (`credentials`, `secret`, `message`, `open-url`, fresh `challenge.id` on retry) + cancel work; `ProvideUSBDevices` `attach`/`detach`/disconnect reconciles `busId` with `SubscribeUSBIPServerStatus`. |
| **Diagnostics** | Network Quality (`0 -> 1 -> 2 -> 3`) and STUN (`0 -> 1 -> 2 -> 3`, `natMapping` in `{0,2,3,4}`, `natFiltering` in `{0,1,2,3}`) emit all phases ending with `isFinal: true`, honor `--fast-tests`, and cancel cleanly. |
| **Scenarios & Determinism** | All 5 scenarios (`full`, `minimal`, `auth-challenges`, `degraded`, `empty`) load cleanly; `--static --seed 42` produces identical snapshots across runs with zero background drift; `POST /_mock/reset` resets live streams without disconnecting them; `POST /_mock/faults` injects errors & latency across all transports. |
| **Resource Safety** | Opening and abruptly cancelling many concurrent streams (including slow readers) produces no deadlocks, panics, or unbounded memory/task leaks. |

---

## 3. Definition of Done

The mock API implementation on branch `1.14` is complete when:
1. All 42 RPCs of sing-box 1.14 `daemon.StartedService` are implemented and verified against this specification.
2. Automated unit, integration, and wire-conformance tests pass across native gRPC, gRPC-Web (binary + text), and gRPC-Web WebSocket transports.
3. Both the real `sing-box-dashboard` (`main`) and the real `sing-box api` 1.14 CLI connect out of the box and exercise every view and interactive action without errors.
