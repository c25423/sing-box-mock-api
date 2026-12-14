# Transport & Protocol Layer (sing-box 1.14)

## Goal

Expose `daemon.StartedService` over the exact same single-port network interface as sing-box 1.14's `"type": "api"` service so that browser dashboards (`sing-box-dashboard` or custom web UIs), the `sing-box api` CLI, and remote GUI clients can connect without any client-side modifications or adapters.

Authoritative references:
- Server: `../refs/sing-box/stable/service/api/*` and `../refs/sing-box/stable/daemon/{server.go,locale.go}`
- Dashboard client: `../refs/sing-box-dashboard/main/src/api/{daemon.ts,websocket.ts,bidirectional.ts}`

---

## Single-Port Protocol Multiplexing

A single TCP listener (default `127.0.0.1:9091`) MUST transparently serve all of the following on the same address and port:

1. **Native gRPC over HTTP/2 (including cleartext `h2c` when TLS is disabled)**
   - Matched when an HTTP/2 request has `Content-Type` starting with `application/grpc` (excluding `application/grpc-web*`).
   - Supports unary, server-streaming, and bidirectional-streaming RPCs.
   - Used by `sing-box api` CLI, GUI clients' Remote Control, and standard gRPC tools (`grpcurl`, etc.).

2. **gRPC-Web over HTTP POST**
   - Matched when `Content-Type` starts with `application/grpc-web` (including **`application/grpc-web+proto`**, sent by `@connectrpc/connect-web` in `sing-box-dashboard`) or `application/grpc-web-text` (including `application/grpc-web-text+proto`, base64-encoded).
   - Translates request/response frames and trailing gRPC status/message trailers into a gRPC-Web trailer frame (`0x80` + 4-byte big-endian length + MIME header block).
   - Must support **trailers-only** responses (e.g., immediate gRPC errors such as `Unauthenticated`, `InvalidArgument`, `Unimplemented`) and incremental chunk flushing for server-streaming RPCs (for both binary and base64 modes).

3. **gRPC-Web over WebSocket**
   - Matched on WebSocket upgrade requests (`Upgrade: websocket` with subprotocol `Sec-WebSocket-Protocol: grpc-websockets`).
   - Must follow the `improbable-eng/grpc-web` WebSocket wire framing used by both sing-box and `sing-box-dashboard`:
     - **Client → Server initial frame:** First binary WS message contains CRLF-delimited ASCII MIME headers (e.g., `content-type: application/grpc-web+proto`, `x-grpc-web: 1`, `accept-language`, and optional `authorization: Bearer <secret>`).
     - **Client → Server message frames:** Binary WS messages beginning with a **6-byte header** (`[0x00, 0x00, uint32be(len)]` — 1-byte WS data opcode `0x00`, 1-byte gRPC compressed flag `0x00`, 4-byte big-endian payload length) followed by protobuf bytes.
     - **Client close / half-close:** Must handle **both** explicit `[0x01]` half-close frames (sent by `improbable-eng/grpc-web`) AND direct WebSocket close without `0x01` (used by `sing-box-dashboard`).
     - **Server → Client framing state machine:**
       1. Send initial response-header metadata frame (`0x80` + 4-byte big-endian length + MIME headers **without** `grpc-status`, e.g., `content-type: application/grpc`).
       2. Send protobuf responses as standard 5-byte gRPC-Web data frames (`[0x00, uint32be(len)]` + protobuf bytes).
       3. **Before closing the WebSocket**, ALWAYS send a final trailer metadata frame (`0x80` + 4-byte big-endian length + MIME trailers containing `grpc-status: <code>\r\n` and, on error, URL-encoded `grpc-message: <msg>\r\n`). Closing the WebSocket without a `grpc-status` trailer causes `sing-box-dashboard` to treat the session as `"websocket closed unexpectedly"`.
     - Periodic WebSocket ping keepalives (e.g., 30s) and message size limits of at least 4 MiB.
   - Required by browsers for bidirectional streaming RPCs (`StartTailscaleSSHSession`, `SendTaildropFiles`, `ProvideUSBDevices`) as well as any server-streaming RPC opened over WebSocket.

4. **Mock Control API (`/_mock/*`)**
   - Evaluated before static dashboard fallback (see [scenarios-and-control.md](./scenarios-and-control.md)).
   - Must never collide with `/daemon.StartedService/*`, `/grpc.health.v1.Health/*`, `/grpc.reflection.*/*`, or `/dashboard/*`.

5. **Optional Static Dashboard Hosting (`/dashboard/`)**
   - Enabled only when a local dashboard directory is provided via CLI configuration (e.g., `--dashboard-dir <path>`).
   - Serves static assets under `/dashboard/` and redirects `/` (and other unmatched non-API GET requests) via `302 Found` to `/dashboard/`, matching sing-box's behavior (and allowing `sing-box-dashboard`'s auto-URL detection to strip `/dashboard/` → `/`).
   - Must NOT auto-download files from GitHub or make outbound network requests.

---

## Standard gRPC Auxiliary Services

The gRPC server MUST register:

- **`daemon.StartedService`** — all 42 RPCs defined in sing-box 1.14's `daemon/started_service.proto`, using the exact package name `daemon` and service name `StartedService` (full method paths `/daemon.StartedService/<Method>`).
- **`grpc.health.v1.Health`** — reporting `SERVING` for `daemon.StartedService` (and overall server health).
- **gRPC Server Reflection** — exposing the exact 1.14 `daemon.StartedService` descriptor (must NOT advertise 1.15-only RPCs or fields).

Do **not** register `daemon.ManagedService` on this listener (matching real sing-box `type: "api"`).

---

## Authentication

- Controlled by an optional configured secret (empty by default = authentication disabled).
- When a secret is configured (at startup or dynamically via `/_mock/config`), matching sing-box's `daemon/server.go`:
  - **All gRPC services** on the listener (`daemon.StartedService`, `grpc.health.v1.Health`, and Server Reflection — unary, server-stream, and bidi-stream, across native gRPC, gRPC-Web, and gRPC-Web WebSocket) MUST verify the `authorization` request metadata header.
  - Exact expected format: `Bearer <secret>` (case-sensitive prefix `"Bearer "`).
  - Missing or invalid credentials MUST fail with gRPC status **`UNAUTHENTICATED`**.
- CORS preflight (`OPTIONS`) requests and localhost `/_mock/*` control endpoints (including `GET /_mock/state` for unauthenticated CI readiness probes) MUST NOT require the sing-box API secret (see [scenarios-and-control.md](./scenarios-and-control.md)).

---

## CORS & Private Network Access

Because dashboard development typically runs a frontend dev server on a different origin (e.g., `http://localhost:5173`) talking to the mock API on `http://127.0.0.1:9091`:

- Default allowed origins: `*` (configurable via CLI).
- Allowed methods: `GET`, `POST`, `OPTIONS` (plus `DELETE`/`PUT`/`PATCH` for `/_mock/*`).
- Allowed headers: `Content-Type`, `Authorization`, `X-Grpc-Web`, `X-User-Agent`, `Grpc-Timeout`, **`Accept-Language`** *(mandatory: `sing-box-dashboard` sends `Accept-Language` on every gRPC-Web request)*, plus optionally `Grpc-Encoding`, `Grpc-Accept-Encoding`.
- Exposed response headers: `Grpc-Status`, `Grpc-Message`, `Grpc-Status-Details-Bin`.
- Support `Access-Control-Allow-Private-Network: true` on preflight responses (enabled by default for dev convenience, configurable).
- Root HTTP `GET /` (when `--dashboard-dir` is not set) should still respond cleanly (e.g., `200 OK` or `404 Not Found`) rather than hanging or dropping the TCP connection, as `sing-box-dashboard` uses a `no-cors` fetch to the base URL to distinguish CORS errors from unreachable servers.

---

## Optional TLS

- Cleartext HTTP/1.1 + `h2c` is the default for zero-friction local use.
- Support optional TLS via either:
  - Explicit certificate and key files (`--tls-cert`, `--tls-key`), OR
  - Auto-generated ephemeral self-signed certificate (`--tls-self-signed`) valid for `localhost` and `127.0.0.1`.
- When TLS is enabled, negotiate ALPN `h2` and `http/1.1` so native gRPC, gRPC-Web, WebSockets, and browsers all work over HTTPS/WSS (important for testing browser features that require a secure context, such as WebUSB or Clipboard APIs).

---

## Localization (`accept-language`)

- Clients pass standard BCP-47 language tags via the `accept-language` gRPC metadata header (over native gRPC, gRPC-Web headers, or WebSocket initial metadata frame).
- The mock server MUST honor `accept-language` using standard BCP-47 tag matching when returning localized text fields:
  - `TailscaleEndpointStatus.stateText`
  - `OpenConnectEndpointStatus.stateText`
  - `OpenVPNEndpointStatus.stateText`
  - `DeprecatedWarning.message`
- For sing-box **1.14**, supported canonical locales are the 5 locales present in `../refs/sing-box/stable/experimental/locale/`:
  - English (`en`, default fallback)
  - Persian (`fa`)
  - Russian (`ru`)
  - Simplified Chinese (`zh-Hans`, also matching aliases like `zh-CN` / `zh-SG`)
  - Traditional Chinese (`zh-Hant`, also matching aliases like `zh-TW` / `zh-HK`)
- Note that `sing-box-dashboard` sends `zh-Hans` and `zh-Hant` canonically; matching both script-based (`zh-Hans`/`zh-Hant`) and region-based (`zh-CN`/`zh-TW`) tags is mandatory.
- Unrecognized or missing `accept-language` falls back cleanly to English (`en`).

---

## Verification Criteria

- `sing-box api --url http://127.0.0.1:9091 version` connects over native HTTP/2 `h2c` and prints version + `apiVersion: 4`.
- `grpcurl -plaintext 127.0.0.1:9091 list` lists `daemon.StartedService` and `grpc.health.v1.Health` (and `describe daemon.StartedService` shows exactly the 42 RPCs of 1.14).
- Browser `application/grpc-web+proto`, `application/grpc-web`, and `application/grpc-web-text` POST requests succeed for unary RPCs, server streams (including `SubscribeServiceStatus` reachability probes that abort after the first message), and error responses (returning proper `grpc-status` / `grpc-message` trailer frames).
- Browser `Sec-WebSocket-Protocol: grpc-websockets` connections succeed for bidirectional streams (`StartTailscaleSSHSession`, `SendTaildropFiles`, `ProvideUSBDevices`) using 6-byte client data frames, sending response headers before data, sending `grpc-status: 0` trailers before closing, and handling both `0x01` half-close and direct WS close.
- With `--secret test123`, unauthenticated or wrong-token calls return `UNAUTHENTICATED` across all three RPC transports (including `Health` and Reflection), while `Bearer test123` succeeds and localhost `GET /_mock/state` remains accessible.
- Passing `accept-language: zh-Hans` (and `zh-CN`) returns Simplified Chinese `stateText` and `DeprecatedWarning.message`; `zh-Hant` (and `zh-TW`) returns Traditional Chinese; omitting it returns English.
- Cross-origin browser preflight (`OPTIONS`) allows `Accept-Language` and exposes `Grpc-Status`, `Grpc-Message`, and `Grpc-Status-Details-Bin`.
