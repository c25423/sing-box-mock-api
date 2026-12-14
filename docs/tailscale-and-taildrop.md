# Tailscale & Taildrop Component (sing-box 1.15)

## Goal

Simulate sing-box 1.15's complete Tailscale management surface—multi-endpoint status, peer topology, exit node switching, interactive login/logout/**reauthentication**, peer latency pings, TLS certificate export, interactive Tailscale SSH terminal sessions, and full Taildrop file transfer—with zero Tailscale account or network setup required.

Authoritative references:
- Server: `../refs/sing-box/testing/daemon/{started_service.proto,started_service.go,started_service_taildrop.go,started_service_tailscale_ssh.go}` and `../refs/sing-box/testing/protocol/tailscale/*`
- Dashboard client: `../refs/sing-box-dashboard/dev/src/views/{TailscaleView,TaildropView,TerminalView}.tsx` and `../refs/sing-box-dashboard/dev/src/lib/{tailscaleSSH,taildropSend}.ts`

---

## 1. Tailscale Status, Peers, Exit Nodes & Auth

### RPCs (1.15)
- `SubscribeTailscaleStatus(Empty) -> stream TailscaleStatusUpdate { endpoints[] }`
- `SetTailscaleExitNode(SetTailscaleExitNodeRequest { endpointTag, stableID }) -> Empty`
- `TailscaleLogout(TailscaleLogoutRequest { endpointTag }) -> Empty`
- `TailscaleReauthenticate(TailscaleReauthenticateRequest { endpointTag }) -> Empty` *(new in 1.15)*
- `StartTailscalePing(TailscalePingRequest { endpointTag, peerIP }) -> stream TailscalePingResponse`
- `GetTailscaleCertificate(TailscaleCertificateRequest { endpointTag, domain, minValiditySeconds }) -> TailscaleCertificate`

### Valid `backendState` Values
Must use the exact state strings from real sing-box (with `stateText` localized via `accept-language`):
- `"NoState"` (Initializing)
- `"InUseOtherUser"` (In use by another user)
- `"NeedsLogin"` (Needs login)
- `"NeedsMachineAuth"` (Needs approval)
- `"Stopped"` (Stopped)
- `"Starting"` (Starting)
- `"Running"` (Running)

### Seeded Topology (`full` Scenario)
Seed at least **two** Tailscale endpoints so multi-endpoint selectors and contrasting states are testable immediately:
1. **Primary Running Endpoint** (e.g., `ts-main`, `backendState: "Running"`, `authURL: ""`, `keyAuth: false` so interactive Logout & Reauthenticate render, `networkName`, `magicDNSSuffix`, `certDomains` populated, `canShareFiles: true`, `waitingFileCount > 0`, `unreadFileCount > 0` so Taildrop nav/badge are visible):
   - `self`: complete `TailscalePeer` (`hostName`, trailing-dot MagicDNS `dnsName` such as `"workstation.tail12345.ts.net."`, `os`, IPv4-first `tailscaleIPs` such as `["100.64.0.1", "fd7a:115c:a1e0::1"]`, `online: true`, `stableID`).
   - `userGroups`: at least 2 non-empty user groups with unique `userID` (`loginName`, `displayName`, `profilePicURL`, `peers` sorted online-first, each with IPv4-first `tailscaleIPs` and trailing-dot `dnsName`) covering diverse peer states:
     - Online peer with `exitNodeOption: true` and valid OpenSSH-format `sshHostKeys` (e.g., `ssh-ed25519 AAAA...`) + `tailscaleIPs` populated (supports exit-node & SSH button visibility)
     - Currently active exit node (`exitNode: true`, also reflected in `endpoint.exitNode`)
     - Online peer with `canReceiveFiles: true` (Taildrop send target)
     - Offline peer (`online: false`, non-zero `lastSeen` in Unix seconds)
     - Key-expired peer (`expired: true`, past `keyExpiry` in Unix seconds)
     - Shared-in peer (`shareeNode: true`)
2. **Secondary Auth-Required Endpoint** (e.g., `ts-work`, `backendState: "NeedsLogin"`, valid `http(s)://` `authURL` so "Open auth URL" and QR code actions render, `keyAuth: false`):
   - Lets the dashboard test login banners, auth URL opening, and empty-peer states without breaking the primary running endpoint.

### Behavioral Rules
- **`SetTailscaleExitNode`**:
  - Validates `endpointTag` exists and is `Running`.
  - If `stableID` is empty: clears `exitNode` (sets all peers' `exitNode: false`).
  - If `stableID` is non-empty: validates peer exists and has `exitNodeOption: true` (else returns `INVALID_ARGUMENT`/`NOT_FOUND`), sets that peer as the active `exitNode`, and pushes an updated `TailscaleStatusUpdate`.
- **`TailscaleLogout`**:
  - Validates `endpointTag` exists.
  - Transitions endpoint to `backendState: "NeedsLogin"`, clears `exitNode` and peers, generates a fresh mock `http(s)://` `authURL`, pushes `TailscaleStatusUpdate`, and emits a Tailscale auth `NotificationEvent` (`typeID: 10`, `identifier: "tailscale-authentication"`, `openURL: <authURL>`).
  - Transitioning back to `Running` via `/_mock/events/tailscale/{tag}/state` MUST clear `authURL` to `""`.
- **`TailscaleReauthenticate`** *(1.15)*:
  - Validates `endpointTag` exists (returns `NOT_FOUND` if unknown).
  - Initiates interactive re-authentication **without** logging out or wiping existing peer/network metadata: generates a fresh mock `http(s)://` `authURL` on the endpoint, pushes `TailscaleStatusUpdate`, and emits a Tailscale auth `NotificationEvent` (`typeID: 10`, `identifier: "tailscale-authentication"`, `openURL: <authURL>`).
  - *(Dashboard UI triggers: `sing-box-dashboard/dev` displays the `"Reauthenticate"` button on the `self` detail drawer when `keyAuth === false && apiVersion >= 5`, and on the status card when `backendState === "NeedsLogin" && authURL === "" && !keyAuth`. Transitioning back to `Running` via `/_mock/events/tailscale/{tag}/state` MUST clear `authURL` to `""`, which also satisfies `sing-box api tailscale reauthenticate` completion checks.)*
- **`StartTailscalePing`**:
  - Validates `endpointTag` and `peerIP` (returns an error if endpoint is not `Running` or peer IP is unknown).
  - Streams periodic `TailscalePingResponse` updates until client cancels:
    - First 1–2 responses simulate a DERP relay path (`isDirect: false`, `derpRegionID`, `derpRegionCode`, e.g., `~45–90ms`).
    - Subsequent responses simulate upgrade to a direct path (`isDirect: true`, `endpoint: "<ip>:<port>"`, lower latency e.g., `~8–25ms`) or peer-relay path (`peerRelay`) for specific peers.
    - For an offline peer, streams responses with non-empty `error` (e.g., `"ping timeout"`).
- **`GetTailscaleCertificate`**:
  - Validates `endpointTag` is `Running` and `domain` is non-empty (and optionally in `certDomains`).
  - Returns a syntactically valid self-signed X.509 certificate PEM (`certificatePEM`) and private key PEM (`privateKeyPEM`) issued for the requested `domain`, with validity honoring `minValiditySeconds` so CLI/cert inspectors parse real CN/SAN/expiry metadata.

---

## 2. Interactive Virtual Tailscale SSH

### RPC
- `StartTailscaleSSHSession(stream TailscaleSSHClientMessage) -> stream TailscaleSSHServerMessage` (bidirectional stream)

### Goal & Safety
Allow full testing of an interactive web SSH terminal (e.g., xterm.js) over gRPC-Web WebSockets and `sing-box api tailscale ssh` **without executing any real host OS commands**.

### Behavioral Rules
1. **Handshake**:
   - First client message MUST be `start` (`TailscaleSSHStart { endpointTag, peerAddress, username, terminalType, columns, rows, widthPixels, heightPixels, hostKeys, forward_agent }`).
   - Validate `endpointTag` is `Running` and target peer exists, is `online: true`, and advertises `sshHostKeys`; otherwise respond with `TailscaleSSHError` and terminate cleanly (with `grpc-status: 0` trailer).
   - Emit optional `TailscaleSSHAuthBanner` (e.g., mock MOTD / banner), then `TailscaleSSHReady`, followed by an initial shell prompt in `TailscaleSSHOutput` (e.g., `<username>@<peerHost>:~$ `).
2. **Interactive Virtual PTY Behavior**:
   - Echo printable characters back via `TailscaleSSHOutput`; handle backspace/delete, Enter (`\r` / `\n`), `Ctrl+C` (interrupt running output / print `^C` + fresh prompt), `Ctrl+D` (EOF / clean exit with code `0`), and `Ctrl+L` (ANSI clear screen).
   - Handle `TailscaleSSHResize { columns, rows, widthPixels, heightPixels }` by updating the virtual terminal dimensions (observable via `stty size`).
   - Support a small built-in set of mock commands returning realistic ANSI-formatted output:
     - `help` — lists available mock commands
     - `whoami`, `pwd`, `uname -a`, `uptime`
     - `ls`, `cat <sample-file>` — virtual home directory files
     - `ip addr`, `tailscale status` — reflects the mock peer's Tailscale IPs & peers
     - `stty size` — prints current `<rows> <columns>` (proves resize messages work)
     - `echo <text>`, `clear`
     - A continuous streaming command (e.g., `ping` or `top`) that streams periodic output until the user sends `Ctrl+C` or `q` (proves real-time bidi streaming & interruption)
     - `exit [code]` — emits `TailscaleSSHExit { exitCode }` and closes the stream cleanly (with `grpc-status: 0` trailer).

---

## 3. Taildrop File Transfer

### RPCs
- `SubscribeTaildropInbox(SubscribeTaildropInboxRequest { endpointTag }) -> stream TaildropInbox`
- `MarkTaildropInboxRead(MarkTaildropInboxReadRequest { endpointTag }) -> Empty`
- `SendTaildropFiles(stream TaildropSendClientMessage) -> stream TaildropSendServerMessage` (bidirectional stream)
- `DownloadTaildropFile(DownloadTaildropFileRequest { endpointTag, name }) -> stream DownloadTaildropFileChunk`
- `DeleteTaildropFile(DeleteTaildropFileRequest { endpointTag, name }) -> Empty`
- `CancelTaildropReceiving(CancelTaildropReceivingRequest { endpointTag, senderID, name }) -> Empty`

### Behavioral Rules
- **Virtual Inbox Store**:
  - Each `Running` endpoint with `canShareFiles: true` maintains an in-memory inbox of `files` (`name`, `size`, `senderName`, `modifiedAt` in Unix seconds) and in-flight `receiving` transfers (`name`, `size`, `receivedBytes`, `senderID`, `senderName`).
  - Seed the primary endpoint in `full` with realistic small sample files (e.g., a UTF-8 `.txt`, a `.json`, and a tiny valid `.png`) with genuine byte contents (`waitingFileCount > 0`, `unreadFileCount > 0`). *(Important: `sing-box-dashboard` hides the Taildrop row and auto-redirects away from `TaildropView` when `files`, `receiving`, and `sending` are all empty.)*
- **`SubscribeTaildropInbox`**:
  - Validates `endpointTag`; immediately emits current `TaildropInbox`, then pushes updates whenever files are added, deleted, or receiving progress changes.
- **`MarkTaildropInboxRead`**:
  - Sets `unreadFileCount = 0` on the endpoint and broadcasts updated `TailscaleStatusUpdate`.
- **`DownloadTaildropFile`**:
  - Validates `endpointTag` and file `name` (returns `NOT_FOUND` if missing).
  - **Strict chunk & size contract:** Sends an initial `DownloadTaildropFileChunk { size: <exact byte length> }` metadata chunk (matching real sing-box), followed by `{ data }` chunks whose concatenated byte length equals `size` **exactly** (including 0-byte files, which still send the initial `{ size: 0 }` chunk). `sing-box-dashboard` treats any byte count mismatch as an `"incomplete download"` error. Supports optional throttling (via fault/config) to test download progress bars.
- **`DeleteTaildropFile`**:
  - Removes the file from the virtual inbox, decrements `waitingFileCount`, and pushes updates to both `SubscribeTaildropInbox` and `SubscribeTailscaleStatus`. Returns `NOT_FOUND` if missing.
- **`SendTaildropFiles`** (bidirectional):
  - Exact sequential wire protocol:
    1. Client sends `start` (`TaildropSendStart { endpointTag, peerStableID, files: [TaildropOutgoingFile { name, size }, ...] }`).
    2. For each file `0 .. N-1` in order, client sends zero or more `chunk` (`TaildropFileChunk { data }`) messages followed by `fileDone` (`TaildropFileDone {}`).
  - Validates endpoint is `Running` and target peer (`peerStableID`) exists with `canReceiveFiles: true` (and validates received bytes match declared `size` when `size >= 0`).
  - Server streams back `TaildropSendServerMessage`:
    - Periodic `progress` (`TaildropSendProgress { fileIndex, sentBytes, fileCompleted }`, ~200ms intervals and `fileCompleted: true` on each `fileDone`) — dashboard upload progress bars rely solely on these messages.
    - Flow-control `receivedBytes` (`int64` cumulative received bytes, ~1 MiB intervals) — unblocks the dashboard's 4 MiB send window.
  - **Server-closes-stream completion:** Immediately after receiving `fileDone` for the last declared file in `start.files`, the server MUST emit the final `TaildropSendProgress { fileIndex, sentBytes, fileCompleted: true }` and **cleanly close the stream (`OK` / `grpc-status: 0`) without waiting for client EOF or `0x01` half-close** (`sing-box-dashboard` does not send half-close after the final `fileDone`).
- **`CancelTaildropReceiving`**:
  - Cancels a matching in-progress receiving entry (either seeded in a scenario or triggered via `/_mock/events/taildrop/{tag}/incoming`), removes it from `receiving`, decrements `receivingFileCount`, emits a `NotificationCancel` (`typeID: 11`), and broadcasts updated `TaildropInbox` + `TailscaleStatusUpdate`.

---

## Verification Criteria

- `SubscribeTailscaleStatus` streams multiple endpoints with valid `backendState` strings, localized `stateText`, `keyAuth: false`, valid `http(s)://` `authURL` (cleared on `Running`), user-grouped peers with valid OpenSSH `sshHostKeys`, and accurate Taildrop counts.
- `SetTailscaleExitNode` switches and clears the active exit node and broadcasts immediately.
- `TailscaleLogout` transitions to `NeedsLogin` with a new `http(s)://` `authURL` and sends a `typeID: 10` notification.
- `TailscaleReauthenticate` generates a fresh `http(s)://` `authURL` and sends a `typeID: 10` notification without clearing existing peers.
- `StartTailscalePing` transitions from DERP (`isDirect: false`) to direct (`isDirect: true`), and reports errors for offline peers.
- `GetTailscaleCertificate` returns parseable X.509 PEM certificate + key matching the requested `domain`.
- `StartTailscaleSSHSession` completes banner → ready → interactive commands → `resize` (`stty size`) → streaming command interrupted by `Ctrl+C` → `exit <code>` over both native gRPC and browser WebSocket.
- `DownloadTaildropFile` emits initial `{ size }` chunk followed by exact matching bytes; `SendTaildropFiles` emits `progress` (`fileCompleted: true`) + `receivedBytes` acks and closes cleanly right after the final `fileDone` without waiting for client half-close; delete, mark-read, and cancel-receiving keep `TaildropInbox` and `TailscaleEndpointStatus` counters in sync.
