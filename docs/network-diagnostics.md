# Network Diagnostics Component (sing-box 1.15)

## Goal

Simulate sing-box's two built-in network diagnostic streaming RPCs—**Network Quality Test** (Apple-style capacity & responsiveness/RPM measurement) and **STUN NAT Discovery Test** (RFC 5780)—with realistic phased progress updates, per-outbound profiles, cancellation handling, and a fast-mode option for automated tests.

Authoritative references:
- Server: `../refs/sing-box/testing/daemon/started_service.proto`, `../refs/sing-box/testing/common/networkquality/networkquality.go`, and `../refs/sing-box/testing/common/stun/stun.go`
- Dashboard client: `../refs/sing-box-dashboard/dev/src/views/ToolsView.tsx` and `../refs/sing-box-dashboard/dev/src/api/format.ts`

---

## 1. Network Quality Test

### RPC
- `StartNetworkQualityTest(NetworkQualityTestRequest) -> stream NetworkQualityTestProgress`

### Request Fields
- `configURL` (optional; empty means default Apple config URL)
- `outboundTag` (optional; empty means default outbound; if specified and unknown, return `NOT_FOUND`)
- `serial` (bool — sequential download then upload vs parallel)
- `maxRuntimeSeconds` (int32 — caps simulated runtime if > 0)
- `http3` (bool — HTTP/3 mode flag)

### Exact Numeric Enum Conventions
- **`phase`**:
  - `0` = Idle
  - `1` = Download
  - `2` = Upload
  - `3` = Done
- **Accuracy fields** (`downloadCapacityAccuracy`, `uploadCapacityAccuracy`, `downloadRPMAccuracy`, `uploadRPMAccuracy`):
  - `0` = Low
  - `1` = Medium
  - `2` = High

### Behavioral Rules
- Streams incremental `NetworkQualityTestProgress` updates (`isFinal: false`) progressing smoothly through phases:
  - `phase: 0` (Idle latency measurement: populates `idleLatencyMs`)
  - `phase: 1` (Download ramp-up: increasing `downloadCapacity` in bits/sec, `downloadRPM`, accuracy climbing `0 -> 1 -> 2`)
  - `phase: 2` (Upload ramp-up: increasing `uploadCapacity` in bits/sec, `uploadRPM`, accuracy climbing `0 -> 1 -> 2`)
  - Final message: `phase: 3` (`Done`), `isFinal: true`, final stable metrics and `elapsedMs`.
- **Per-outbound variation**: Different mock outbounds produce distinct realistic profiles (e.g., `direct` high throughput / high RPM; a proxy node moderate throughput / slightly higher idle latency; a designated degraded/broken node emits a final message with non-empty `error` and `isFinal: true`).
- **Timing & cancellation**:
  - Default mode: completes in ~3–5 seconds (bounded by `maxRuntimeSeconds` if smaller), emitting progress ticks every ~250ms.
  - Fast-tests mode (`--fast-tests`): completes in ~100–300ms while still emitting all phases (`0 -> 1 -> 2 -> 3`) so UI tests see every phase transition without slowing down CI.
  - Cancelling the client stream immediately stops emission and releases resources.

---

## 2. STUN NAT Type Test

### RPC
- `StartSTUNTest(STUNTestRequest) -> stream STUNTestProgress`

### Request Fields
- `server` (optional STUN server host:port)
- `outboundTag` (optional; if specified and unknown, return `NOT_FOUND`)

### Exact Numeric Enum Conventions
*(Note: `natMapping` and `natFiltering` intentionally use DIFFERENT integer offsets in sing-box and `sing-box-dashboard`!)*

- **`phase`**:
  - `0` = Binding
  - `1` = NAT Mapping
  - `2` = NAT Filtering
  - `3` = Done
- **`natMapping`** *(integer `1` is reserved/unused)*:
  - `0` = Unknown
  - `2` = Endpoint-Independent
  - `3` = Address-Dependent
  - `4` = Address-and-Port-Dependent
- **`natFiltering`**:
  - `0` = Unknown
  - `1` = Endpoint-Independent
  - `2` = Address-Dependent
  - `3` = Address-and-Port-Dependent

### Behavioral Rules
- Streams phased `STUNTestProgress` updates (`isFinal: false`) followed by a final summary (`phase: 3`, `isFinal: true`):
  1. `phase: 0` (Binding) → discovers `externalAddr` (e.g., `"203.0.113.42:51820"`) and `latencyMs`.
  2. `phase: 1` (NAT Mapping) → populates `natMapping` (`2`, `3`, or `4`) and `natTypeSupported: true`.
  3. `phase: 2` (NAT Filtering) → populates `natFiltering` (`1`, `2`, or `3`).
  4. `phase: 3` (`Done`, `isFinal: true`) → complete result.
- **Per-outbound variation**: Different mock outbounds return distinct realistic NAT profiles (e.g., `direct` → `natMapping: 2` (Endpoint-Independent) + `natFiltering: 3` (Address-and-Port-Dependent); a proxy outbound → `natMapping: 4` (Address-and-Port-Dependent) or `natTypeSupported: false`; a designated failing node → `isFinal: true` with non-empty `error`).
- **Timing & cancellation**:
  - Default mode: completes in ~1.5–2.5 seconds across the 4 phases.
  - Fast-tests mode (`--fast-tests`): completes in ~50–150ms while emitting all 4 phases.
  - Honors client cancellation immediately.

---

## Verification Criteria

- Both `StartNetworkQualityTest` and `StartSTUNTest` emit strictly ordered phase transitions ending in `phase: 3` with `isFinal: true`.
- `StartSTUNTest` emits `natMapping` values from `{0, 2, 3, 4}` (never `1`) and `natFiltering` values from `{0, 1, 2, 3}`.
- Unknown `outboundTag` returns an error (`NOT_FOUND`).
- `--fast-tests` accelerates both tests while preserving all intermediate phase emissions.
- Aborting a test mid-stream terminates cleanly on the server without leaking timers or background tasks.
