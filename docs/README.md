# sing-box 1.14 Mock API — System Specification

## Purpose

This project provides a standalone mock server for the **sing-box 1.14 native API service** (`"type": "api"`, gRPC service `daemon.StartedService`).

Its goal is to let dashboard developers and automated test suites exercise **every feature of a sing-box 1.14 dashboard**—including features that are impractical to provision in local or CI test environments (such as Tailscale networks, Taildrop, Tailscale SSH, OpenConnect, OpenVPN, USB/IP, Network Quality, and STUN)—without starting a real sing-box instance, creating TUN interfaces, or connecting to real external services.

## Target Compatibility

| Property | Target Value |
|---|---|
| Upstream sing-box track | **1.14 (`stable`)** |
| Upstream server reference | `../refs/sing-box/stable` |
| Official dashboard client reference | `../refs/sing-box-dashboard/main` |
| Native API contract | `daemon.StartedService` (`daemon/started_service.proto`) |
| `apiVersion` (`GetVersion`) | `4` |
| Supported RPC count | **42 RPCs** |
| Localization coverage | 5 canonical BCP-47 locales (`en`, `fa`, `ru`, `zh-Hans`, `zh-Hant`, with aliases such as `zh-CN`/`zh-TW`) |
| Usage & licensing context | Private testing only; builders may directly reference or adapt upstream schemas, wire bridges, and locale tables from `../refs/sing-box/stable` if helpful for their chosen tech stack. |

### Explicitly Out of Scope

- **Legacy Clash API** (`experimental.clash_api`)
- **Local daemon management API** (`daemon.ManagedService`, `desktop.DesktopService`, `desktop.ApplicationService`) — real sing-box `type: "api"` does not expose these remotely
- **V2Ray Stats API** (`experimental.v2ray_api`), **SSM API** (`type: "ssm-api"`), and **debug pprof** (`experimental.debug`)
- Any real OS network side effects (no TUN, no real proxying, no real SSH execution, no real external network requests)

## How to Use These Docs (For Builders)

These documents define **goals, external contracts, observable behavior, user experience, and verification criteria**—not internal implementation details.

- **Implementation freedom:** Builders may choose any programming language, framework, or internal code organization, provided the resulting executable satisfies all wire contracts, behavioral invariants, CLI/HTTP ergonomics, and verification criteria described here.
- **Ground-truth references:**
  - Treat `../refs/sing-box/stable` (especially `daemon/started_service.proto`, `daemon/started_service*.go`, `service/api/*`, `constant/proxy.go`, and `experimental/locale/*`) as the authoritative server-side reference for sing-box 1.14.
  - Treat `../refs/sing-box-dashboard/main` (especially `src/api/*` and `src/views/*`) as the authoritative web-client consumer reference for sing-box 1.14.

## Overall System Picture

```text
  ┌─────────────────────┐   ┌──────────────────┐   ┌──────────────────────────┐
  │ sing-box Dashboard  │   │ sing-box api CLI │   │ E2E Test Harness / Dev   │
  │ (Browser: gRPC-Web  │   │ & Remote GUI     │   │ (HTTP JSON control API   │
  │  + WebSocket)       │   │ (Native gRPC H2) │   │  + optional web panel)   │
  └──────────┬──────────┘   └────────┬─────────┘   └────────────┬─────────────┘
             │                       │                          │
             └───────────────┬───────┴──────────────────────────┘
                             ▼
      ┌────────────────────────────────────────────────────────────────┐
      │              Transport & Protocol Layer (1 Port)               │
      │  Native gRPC (H2/h2c) · gRPC-Web · gRPC-Web WS · CORS · Auth   │
      │  Health · Reflection · Locale · Optional TLS & /dashboard/     │
      │  Localhost-guarded /_mock/* Control & Fault-Injection Layer    │
      └──────────────────────────────┬─────────────────────────────────┘
                                     ▼
      ┌────────────────────────────────────────────────────────────────┐
      │              Coherent State & Simulation Engine                │
      │  Authoritative in-memory state · 4 streaming semantics         │
      │  Seeded Live & Static simulation · Scenario & Fixture loader   │
      └───────┬──────────────────┬───────────────────┬─────────────────┘
              ▼                  ▼                   ▼
      ┌───────────────┐  ┌───────────────┐  ┌──────────────────────────┐
      │   Core API    │  │  Tailscale &  │  │  VPNs (OpenConnect,      │
      │  Status, Logs │  │   Taildrop    │  │  OpenVPN), USB/IP, &     │
      │  Groups, Mode │  │  Peers, Ping  │  │  Network Diagnostics     │
      │  Connections  │  │  Certs, SSH   │  │  (NetworkQuality, STUN)  │
      └───────────────┘  └───────────────┘  └──────────────────────────┘
```

## Component Map

| Document | Component | What It Defines |
|---|---|---|
| [transport-and-protocol.md](./transport-and-protocol.md) | Transport & Protocol Layer | Single-port multiplexing (gRPC, gRPC-Web, gRPC-Web WS), auth, CORS, TLS, health, reflection, `accept-language`, static dashboard hosting |
| [state-and-simulation.md](./state-and-simulation.md) | State & Simulation Engine | Cross-feature coherence invariants, 4 streaming patterns, exact timestamp/interval units, live vs deterministic static simulation |
| [core-api.md](./core-api.md) | Core Dashboard API | Lifecycle, version, traffic/status, logs, groups/outbounds/URLTest, Clash mode, connections, notifications, deprecation warnings |
| [tailscale-and-taildrop.md](./tailscale-and-taildrop.md) | Tailscale & Taildrop | Multi-endpoint status, peers, exit nodes, logout, ping, certs, interactive virtual SSH terminal, Taildrop inbox/send/download/delete/cancel |
| [vpn-and-usbip.md](./vpn-and-usbip.md) | VPN Endpoints & USB/IP | Interactive OpenConnect & OpenVPN auth challenge state machines, tunnel info, USB/IP server status & dynamic device attach/detach |
| [network-diagnostics.md](./network-diagnostics.md) | Network Diagnostics | Phased streaming progress & results for Network Quality (RPM/capacity) and STUN NAT discovery tests |
| [scenarios-and-control.md](./scenarios-and-control.md) | Scenarios, CLI & Control API | CLI flags, built-in scenarios, custom fixtures, `/_mock/*` reset/simulation/event/fault-injection API, optional `/_mock/` panel |
| [verification.md](./verification.md) | Verification & Acceptance | Real-client (`sing-box api` + `sing-box-dashboard`) wire conformance checks, behavioral test matrix, and definition of done |

## Keeping Docs Aligned with Upstream Updates

Each branch in this repository corresponds to one sing-box minor version (`1.14`, `1.15`, future `1.16`, ...):

1. Create a new branch from the previous minor version (e.g., branch `1.16` from `1.15`).
2. Diff both upstream references:
   - `refs/sing-box/` (`daemon/started_service.proto`, `daemon/started_service*.go`, `service/api/*`, `experimental/locale/*`, `constant/proxy.go`)
   - `refs/sing-box-dashboard/` (`proto/`, `src/api/*`, `src/app/capabilities.ts`, `src/views/*`)
3. Update only the affected component docs (API version, added/changed/removed RPCs, wire framing, state strings, locales, scenarios, and verification checks).
4. Hand the updated `docs/` to a builder agent to upgrade the mock implementation on that branch to match.
