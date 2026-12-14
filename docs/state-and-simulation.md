# State & Simulation Engine (sing-box 1.15)

## Goal

Maintain a single, internally consistent, reactive in-memory model of a running sing-box 1.15 instance so that every page and widget in a dashboard reflects the same ground truth—and updates in real time when the user performs actions or when background activity occurs.

---

## Streaming Semantics

`daemon.StartedService` uses **four distinct streaming patterns**. Every streaming RPC must follow its exact pattern:

| Pattern | RPCs | Required Behavior |
|---|---|---|
| **1. Snapshot Stream** | `SubscribeServiceStatus`, `SubscribeGroups`, `SubscribeOutbounds`, `SubscribeClashMode`, `SubscribeTailscaleStatus`, `SubscribeTaildropInbox`, `SubscribeUSBIPServerStatus`, `SubscribeOpenConnectStatus`, `SubscribeOpenVPNStatus`, `SubscribeIKEv2Status` | Immediately emit the current complete state snapshot upon subscription. Whenever the underlying domain state changes, push an updated snapshot to all active subscribers. Slow subscribers MUST NOT block state mutations or other subscribers (coalesce to latest snapshot). |
| **2. Ring-Buffer + Append Stream** | `SubscribeLog` | Maintain a bounded log buffer (default 3,000 entries, matching sing-box). On subscribe, emit buffered entries in an initial message with `reset: true`, then stream new entries as batches (`reset: false`). On `ClearLogs`, empty the buffer and emit `reset: true` (empty messages) to all subscribers. |
| **3. Interval Telemetry & Delta Stream** | `SubscribeStatus`, `SubscribeConnections` | Honor the client-supplied `interval` (nanoseconds; default `1s` if `<= 0`, clamped to a safe lower bound such as `100ms`). `SubscribeConnections` sends all current connections on subscribe with `reset: true` (`CONNECTION_EVENT_NEW`), then emits periodic delta batches (`NEW`, `UPDATE` with delta-only `uplinkDelta`/`downlinkDelta` plus an idle zero-delta flush when traffic pauses, and `CLOSED` with `closedAt`). |
| **4. Ephemeral Event Stream** | `SubscribeNotifications` | Stream live `NotificationEvent` items (`send` or `cancel`) as events occur (e.g., Tailscale auth required, Taildrop file arriving/completed, or manually injected via `/_mock/events/notification`). No historical replay required unless an active notification is re-triggered. |

All streams MUST cleanly exit and release resources when the client disconnects or cancels the call.

---

## Exact Wire Units & Conventions

Dashboards and CLI clients rely on exact numeric units. Matching sing-box's mixed timestamp units is mandatory:

| Field | Wire Unit | Notes |
|---|---|---|
| `StartedAt.startedAt` | **Unix milliseconds** | Instance start time |
| `Connection.createdAt` | **Unix milliseconds** | Connection creation time |
| `Connection.closedAt` & `ConnectionEvent.closedAt` | **Unix milliseconds** | `0` while active; Unix ms once closed |
| `GroupItem.urlTestTime` | **Unix seconds** | `0` if never tested |
| `TailscalePeer.keyExpiry` | **Unix seconds** | `0` if key expiry disabled |
| `TailscalePeer.lastSeen` | **Unix seconds** | Last activity timestamp |
| `TaildropFile.modifiedAt` | **Unix seconds** | File receipt/modification time |
| `OpenConnectTunnelInfo.connectedSince` | **Unix seconds** | Tunnel establishment time |
| `OpenVPNTunnelInfo.connectedSince` | **Unix seconds** | Tunnel establishment time |
| `IKEv2TunnelInfo.connectedSince` | **Unix seconds** | Tunnel establishment time |
| `OpenVPNChallenge.deadline` | **Unix seconds** | `0` if no deadline |
| `SubscribeStatusRequest.interval` | **Nanoseconds** | `<= 0` defaults to `1,000,000,000` (1s) |
| `SubscribeConnectionsRequest.interval` | **Nanoseconds** | `<= 0` defaults to `1,000,000,000` (1s) |

---

## Cross-Feature Coherence Invariants

The state engine MUST preserve these relationships at all times—never generate disconnected random numbers on separate endpoints:

1. **Status ↔ Connections:**
   - `Status.connectionsIn` and `Status.connectionsOut` MUST match the count of currently open connections in the connection tracker.
   - `Status.uplink` / `Status.downlink` (current tick rate) and `Status.uplinkTotal` / `Status.downlinkTotal` (cumulative totals) MUST equal the sum of traffic deltas across connections (including totals from previously closed connections).
   - Closing a connection via `CloseConnection` or `CloseAllConnections` immediately reduces active connection counts and emits `CONNECTION_EVENT_CLOSED`.

2. **Groups ↔ Outbounds ↔ Connections:**
   - `SubscribeOutbounds` includes **all** outbounds (groups and leaf outbounds) AND endpoints (e.g., `tailscale`, `wireguard`, `openconnect`, `openvpn-client`, `ikev2-client`, `masque-client`, `tailcat`) as `GroupItem` entries using lowercase `constant/proxy.go` wire type strings.
   - Running `URLTest` updates `urlTestTime` and `urlTestDelay` consistently in **both** `SubscribeGroups` and `SubscribeOutbounds`, and updates a `urltest` group's `selected` outbound to the lowest non-zero delay member.
   - Calling `SelectOutbound` or `SetGroupExpand` MUST immediately broadcast the updated `SubscribeGroups` snapshot (clients such as `sing-box-dashboard` hold optimistic pending UI state until the broadcast confirms the change). `SelectOutbound` also logs an `INFO` entry and affects the `chainList` / `outbound` chosen for newly simulated connections.

3. **Clash Mode ↔ Routing & Logs:**
   - Calling `SetClashMode` updates `GetClashModeStatus`, MUST immediately broadcast on `SubscribeClashMode` (clearing client optimistic pending state), logs an `INFO` entry, and changes how newly simulated connections are routed (e.g., `Direct` routes via `direct`; `Global` routes via the primary proxy group; `Rule` mixes rule-matched routes).

4. **Tailscale ↔ Taildrop ↔ Notifications:**
   - `TailscaleEndpointStatus.waitingFileCount`, `receivingFileCount`, and `unreadFileCount` MUST always stay strictly synchronized with the corresponding endpoint's `TaildropInbox` state.
   - `MarkTaildropInboxRead` zeroes `unreadFileCount` and pushes updates to `SubscribeTailscaleStatus`.
   - `TailscaleLogout` transitions the endpoint to `NeedsLogin`, sets a fresh `authURL`, clears active exit node, and emits a Tailscale authentication notification (`typeID: 10`).
   - `TailscaleReauthenticate` generates a fresh `authURL` and emits a Tailscale authentication notification (`typeID: 10`) without clearing endpoint membership/peers.

5. **Reset Atomicity:**
   - Resetting state via `/_mock/reset` atomically replaces the entire state model with the target scenario/fixture and pushes fresh snapshots (and `reset: true` frames to `SubscribeLog` and `SubscribeConnections`) to all already-connected subscribers without dropping their connections.

---

## Simulation Modes (Live vs. Static)

The simulation engine MUST be driven by a **seedable pseudo-random number generator** (`--seed <int>`):

1. **Live Mode (default — for interactive UI development):**
   - Background simulation ticks run automatically (e.g., every 1s).
   - Periodically opens realistic new connections, increments upload/download bytes on active connections, closes older connections (retaining recent closed connections in history so "Closed" views work), fluctuates memory/goroutine gauges within realistic bounds, increments online Tailscale peer `rxBytes`/`txBytes`, and emits realistic log lines across log levels.
   - Given the same `--seed` and scenario, initial state is reproducible.

2. **Static Mode (`--static` — for automated E2E tests and visual regression):**
   - Loads the exact initial state for the chosen scenario/fixture and `--seed`, then runs **zero** background timers.
   - State changes **only** in response to explicit RPC mutations (e.g., `SelectOutbound`, `CloseConnection`) or explicit `/_mock/*` control calls (such as `POST /_mock/simulation` with `step: N` to advance simulation deterministically by `N` ticks).

---

## Verification Criteria

- Active connection counts and cumulative traffic totals reported by `SubscribeStatus` agree with the connections reported by `SubscribeConnections` before and after `CloseConnection` / `CloseAllConnections`.
- Running `URLTest` updates the same `urlTestDelay` and `urlTestTime` values in both `SubscribeGroups` and `SubscribeOutbounds`.
- `SelectOutbound`, `SetGroupExpand`, and `SetClashMode` immediately push updated snapshots on their respective streams.
- Deleting a Taildrop file or calling `MarkTaildropInboxRead` immediately updates `waitingFileCount` / `unreadFileCount` in `SubscribeTailscaleStatus`.
- In `--static --seed 42` mode, two consecutive runs produce identical initial snapshots across all `Subscribe*` streams with zero unexpected background drift.
- Slow or stalled stream readers never deadlock mutations on other active clients.
