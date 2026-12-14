# Core Dashboard API Component (sing-box 1.15)

## Goal

Simulate all core runtime, observability, routing-control, and connection-management RPCs of `daemon.StartedService` (19 RPCs) with realistic data diversity so every standard sing-box 1.15 dashboard view—Overview, Logs, Proxies/Groups, Clash Mode, Connections, Notifications, and Deprecation Banners—can be thoroughly developed and tested.

Authoritative references:
- Server: `../refs/sing-box/testing/daemon/{started_service.proto,started_service.go}` and `../refs/sing-box/testing/constant/proxy.go`
- Dashboard client: `../refs/sing-box-dashboard/dev/src/views/{OverviewView,LogsView,GroupsView,ConnectionsView}.tsx`

---

## 1. Metadata, Lifecycle & Warnings

### RPCs
- `GetVersion(Empty) -> Version { version, apiVersion }`
- `GetStartedAt(Empty) -> StartedAt { startedAt }`
- `SubscribeServiceStatus(Empty) -> stream ServiceStatus { status, errorMessage }`
- `GetDeprecatedWarnings(Empty) -> DeprecatedWarnings { warnings[] }`
- `SubscribeNotifications(Empty) -> stream NotificationEvent { send | cancel }`

### Behavioral Rules
- **`GetVersion`**: Returns a configurable sing-box 1.15 version string (default e.g. `"1.15.0-mock"`) and **`apiVersion: 5`**.
- **`GetStartedAt`**: Returns Unix **milliseconds** of when the mock service entered `STARTED` (reset on `/_mock/reset` or service restart simulation). Used by dashboards to render live server uptime once `STARTED`.
- **`SubscribeServiceStatus`**:
  - Uses exact proto enum `ServiceStatus.Type`: `IDLE (0)`, `STARTING (1)`, `STARTED (2)`, `STOPPING (3)`, `FATAL (4)`.
  - **Reachability & auth probe:** `sing-box-dashboard` checks server reachability and credentials by opening `SubscribeServiceStatus`, waiting for the first message, and immediately aborting the stream. The mock MUST emit the current status immediately on subscribe and handle immediate client cancellation cleanly.
  - Defaults to `STARTED` in standard scenarios; can be transitioned at runtime via `/_mock/service-status` (including `FATAL` with a non-empty `errorMessage`).
- **`GetDeprecatedWarnings`**:
  - Exact fields on `DeprecatedWarning`: `{ message, impending, migrationLink, description, deprecatedVersion, scheduledVersion }`.
  - Default `full` scenario includes at least **two** warnings: one regular (`impending: false`, e.g., 1.15's `tun.stack` deprecation) and one urgent (`impending: true`), with valid `http(s)://` `migrationLink` URLs (required for the dashboard's `"Documentation"` button to appear) and localized `message` (honoring `accept-language` across 52 locales).
  - **Repeatable by default:** Unlike real sing-box's drain-once manager, the mock MUST return seeded warnings non-destructively on repeated calls so browser reloads during development and E2E testing consistently observe them (`empty` and `minimal` scenarios return an empty list).
- **`SubscribeNotifications`**:
  - Emits `Notification { identifier, typeName, typeID, title, subtitle, body, openURL }` or `NotificationCancel { identifier, typeID }`.
  - Uses real sing-box conventions for built-in events:
    - Tailscale auth: `typeID: 10`, `typeName: "Tailscale Authentication Notifications"`, `identifier: "tailscale-authentication"`, `openURL: <authURL>`.
    - Taildrop: `typeID: 11`, `typeName: "Taildrop Notifications"`, `identifier: "taildrop/<endpointTag>/<fileName>"`.

---

## 2. Live Status & Traffic Telemetry

### RPC
- `SubscribeStatus(SubscribeStatusRequest { interval }) -> stream Status`

### Fields & Behavioral Rules
- `memory` (bytes), `goroutines`, `connectionsIn`, `connectionsOut`, `trafficAvailable` (bool), `uplink` (bytes/tick), `downlink` (bytes/tick), `uplinkTotal` (bytes), `downlinkTotal` (bytes).
- Emits immediately on subscribe, then every `interval` nanoseconds (default `1s`).
- Values are strictly coupled to the connection state engine (see [state-and-simulation.md](./state-and-simulation.md)).
- `trafficAvailable` defaults to `true` and can be toggled to `false` via `/_mock/config` (when `false`, `uplink`/`downlink`/totals report `0`) so dashboards can test hiding or adapting speed displays.

---

## 3. Logs

### RPCs
- `SubscribeLog(Empty) -> stream Log { messages[]{ level, message }, reset }`
- `GetDefaultLogLevel(Empty) -> DefaultLogLevel { level }`
- `ClearLogs(Empty) -> Empty`

### Behavioral Rules
- Uses exact protobuf `LogLevel` enum: `PANIC (0)`, `FATAL (1)`, `ERROR (2)`, `WARN (3)`, `INFO (4)`, `DEBUG (5)`, `TRACE (6)`.
- Initial `full` scenario seeds a realistic startup + activity log history containing multiple levels (`INFO`, `WARN`, `DEBUG`, `ERROR`) AND includes sample **ANSI SGR colored log lines** (using single-attribute SGR codes such as standard `30`–`37` colors + `\x1b[0m` reset, compatible with sing-box and `sing-box-dashboard`'s style-replacement ANSI parser) alongside plain lines so ANSI rendering and ANSI-stripped search/copy are exercised.
- `SubscribeLog` sends the buffered history first with `reset: true`, then streams live entries (`reset: false`).
- `GetDefaultLogLevel` is queried when the service is `STARTING`/`STARTED` and re-queried by `sing-box-dashboard` whenever a `Log` message arrives with `reset: true`.
- `ClearLogs` empties the ring buffer and immediately broadcasts `Log { reset: true, messages: [] }` to all active log subscribers.
- User mutations (`SelectOutbound`, `SetClashMode`, `CloseAllConnections`, VPN/IKEv2 transitions, Tailscale actions) append realistic corresponding log entries.

---

## 4. Outbound Groups, Outbounds & URLTest

### RPCs
- `SubscribeGroups(Empty) -> stream Groups { group[] }`
- `SubscribeOutbounds(Empty) -> stream OutboundList { outbounds[] }`
- `SelectOutbound(SelectOutboundRequest { groupTag, outboundTag }) -> Empty`
- `URLTest(URLTestRequest { outboundTag }) -> Empty`
- `SetGroupExpand(SetGroupExpandRequest { groupTag, isExpand }) -> Empty`

### Wire Type Convention & Data Richness
- **Lowercase wire `type` strings:** `Group.type` and `GroupItem.type` MUST use sing-box's exact **lowercase** `constant/proxy.go` identifiers (e.g., `"selector"`, `"urltest"`, `"direct"`, `"block"`, `"shadowsocks"`, `"vless"`, `"vmess"`, `"trojan"`, `"hysteria2"`, `"tuic"`, `"anytls"`, `"wireguard"`, `"tailscale"`, `"openconnect"`, `"openvpn-client"`, **`"ikev2-client"`**, **`"masque-client"`**, **`"tailcat"`**), NOT Title Case display labels—clients map these lowercase strings to UI labels.
- Default `full` scenario MUST seed realistic, non-trivial topology (note: `sing-box-dashboard` hides the Groups tab completely if `group[]` is empty):
  - **Nested groups**: e.g., a top-level `"selector"` (`proxy`, `selectable: true`) containing a `"urltest"` group (`auto`, `selectable: false`), manual proxy nodes across diverse 1.15 protocol types (`"shadowsocks"`, `"vless"`, `"vmess"`, `"trojan"`, `"hysteria2"`, `"tuic"`, `"anytls"`, `"wireguard"`, `"masque-client"`, `"tailcat"`), and `"direct"`.
  - A second `"selector"` group (e.g., `streaming` or `ai`) to exercise multi-group UI layouts and `isExpand` state.
  - `SubscribeOutbounds` returns **all outbounds (both groups and leaf outbounds) plus endpoints** (`"tailscale"`, `"openconnect"`, `"openvpn-client"`, `"ikev2-client"`), matching real sing-box behavior (consumed by the Network Quality and STUN outbound pickers).
  - Seed initial `urlTestDelay` values spanning all dashboard latency buckets—fast (`< 800ms`), moderate (`800–1499ms`), slow (`>= 1500ms`), and timed-out/untested (`0`)—so every latency badge state is exercised immediately.
- **`SelectOutbound`**:
  - Validates that `groupTag` exists, is selectable (`"selector"`), and contains `outboundTag`; otherwise returns `INVALID_ARGUMENT` or `NOT_FOUND`.
  - Updates `selected` and immediately broadcasts to `SubscribeGroups` (required to settle optimistic UI state).
- **`URLTest`**:
  - Accepts either a group tag or an individual outbound tag; returns `NOT_FOUND` if unknown.
  - Simulates realistic measurement delay (short/fast when `--fast-tests` is enabled), updates `urlTestTime` (Unix seconds) and `urlTestDelay` (ms, `0` for simulated unreachable/timeout nodes), broadcasts to both `SubscribeGroups` and `SubscribeOutbounds`, and re-selects the fastest healthy node for any affected `"urltest"` group.
- **`SetGroupExpand`**:
  - Persists `isExpand` on `groupTag` and immediately broadcasts the updated `Groups` snapshot to all subscribers.

---

## 5. Clash Mode

### RPCs
- `GetClashModeStatus(Empty) -> ClashModeStatus { modeList[], currentMode }`
- `SubscribeClashMode(Empty) -> stream ClashMode { mode }`
- `SetClashMode(ClashMode { mode }) -> Empty`

### Behavioral Rules
- Default `modeList`: `["Rule", "Global", "Direct"]` (note: `sing-box-dashboard` hides the Clash Mode card unless `modeList.length > 1`); default `currentMode`: `"Rule"`.
- `SetClashMode` matches against `modeList` (case-insensitive match normalized to canonical entry, or returns `INVALID_ARGUMENT` if not in `modeList`), updates `currentMode`, and immediately pushes the new `ClashMode` to all `SubscribeClashMode` subscribers.

---

## 6. Connections

### RPCs
- `SubscribeConnections(SubscribeConnectionsRequest { interval }) -> stream ConnectionEvents { events[], reset }`
- `CloseConnection(CloseConnectionRequest { id }) -> Empty`
- `CloseAllConnections(Empty) -> Empty`

### Data Richness & Behavioral Rules
- Every `Connection` message should populate realistic fields across the seeded/simulated pool so filtering, searching, sorting, and detail drawers can all be verified:
  - Networks: both `"tcp"` and `"udp"`.
  - IP versions: both `4` and `6`.
  - Lowercase `inboundType` and `outboundType` (e.g., `"tun"`, `"mixed"`, `"shadowsocks"`, `"vless"`, `"masque-client"`, `"direct"`).
  - Realistic `source` (`ip:port`), `destination` (`ip:port`), `domain`, `protocol` (`tls`, `http`, `quic`, `dns`), `rule` (e.g., `"domain_suffix=github.com => route(proxy)"`, `"final"`), `outbound`, `outboundType`.
  - **`chainList` wire order (leaf-first, outer-group-last):** Matches sing-box's `trafficcontrol` order, e.g. `["jp-01", "auto", "proxy"]` (and `["direct"]`). Dashboards reverse `chainList` for display (`"proxy / auto / jp-01"`).
  - `processInfo`: mix of desktop entries (`processId`, `userId`, `userName`, `processPath`) and mobile-style entries (`packageNames`), plus connections without `processInfo`.
  - Optional `user` (inbound auth user) and `fromOutbound` (chained outbound) on sample connections.
  - Mix of **active** connections (`closedAt == 0`) and **recently closed** connections (`closedAt > 0`) so both Active and Closed tabs are populated.
- **`SubscribeConnections`**:
  - If `connectionTrackingAvailable` is toggled off via `/_mock/config`, returns `UNIMPLEMENTED` (`"connection tracking not available"`), matching real sing-box (causing `sing-box-dashboard` to stop retrying and display the connection-tracking hint).
  - Sends initial full list as `CONNECTION_EVENT_NEW` with `reset: true`.
  - Subsequent ticks emit:
    - `CONNECTION_EVENT_NEW` (full `connection` payload)
    - `CONNECTION_EVENT_UPDATE` (**delta-only**: `{ type, id, uplinkDelta, downlinkDelta }` with no `connection` payload — clients set per-second rates from these deltas and accumulate totals; when an active connection transfers `0` bytes after a tick with traffic, emit one zero-delta `UPDATE` `{ uplinkDelta: 0, downlinkDelta: 0 }` so displayed rates reset to `0 B/s`)
    - `CONNECTION_EVENT_CLOSED` (with `closedAt` in Unix ms).
- **`CloseConnection`**:
  - Marks the matching active connection closed (`closedAt = nowMs`), emits `CONNECTION_EVENT_CLOSED`, and updates active connection counts. Returns `NOT_FOUND` if the ID does not exist.
- **`CloseAllConnections`**:
  - Closes all active connections, emits `CONNECTION_EVENT_CLOSED` for each, and zeroes live active counts.

---

## Verification Criteria

- `GetVersion` returns `apiVersion: 5`; `GetStartedAt` returns Unix milliseconds; `SubscribeServiceStatus` immediately emits `STARTED` and handles immediate client abort cleanly.
- `Group.type`, `GroupItem.type`, `Connection.inboundType`, and `Connection.outboundType` are lowercase `constant/proxy.go` identifiers.
- `Connection.chainList` is ordered leaf-first, outer-group-last (`["jp-01", "auto", "proxy"]`); `CONNECTION_EVENT_UPDATE` emits delta-only updates plus an idle zero-delta reset.
- `SelectOutbound` on a `"selector"` broadcasts updated `SubscribeGroups`; calling it on a `"urltest"` group or with an invalid target fails with an error.
- `SetGroupExpand` toggles `isExpand` across all connected `SubscribeGroups` subscribers.
- `URLTest` updates `urlTestTime` (Unix seconds) and `urlTestDelay` in both `SubscribeGroups` and `SubscribeOutbounds`, and updates `"urltest"` group selection when a faster node wins.
- `SetClashMode` updates both `GetClashModeStatus` and live `SubscribeClashMode` streams.
- `ClearLogs` clears the log buffer and sends `reset: true` to live `SubscribeLog` subscribers; seeded logs include ANSI color lines.
- `CloseConnection` and `CloseAllConnections` emit `CONNECTION_EVENT_CLOSED` with non-zero `closedAt` (Unix ms) and immediately drop `Status.connectionsIn`/`connectionsOut`.
- `GetDeprecatedWarnings` returns repeatable warnings with `http(s)://` `migrationLink` and localized `message` matching `accept-language`.
