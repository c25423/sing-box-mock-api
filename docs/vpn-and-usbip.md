# VPN Endpoints & USB/IP Component (sing-box 1.14)

## Goal

Simulate sing-box 1.14's interactive VPN endpoint status/authentication flows (**OpenConnect**, **OpenVPN**) and **USB/IP** server status + dynamic device sharing without requiring corporate VPN servers, SSO portals, or physical USB hardware.

Authoritative references:
- Server: `../refs/sing-box/stable/daemon/{started_service.proto,started_service.go,started_service_usbip.go}` and `../refs/sing-box/stable/adapter/{openconnect.go,openvpn.go,usbip.go}`
- Dashboard client: `../refs/sing-box-dashboard/main/src/views/{OpenConnectView,OpenVPNView,UsbipView}.tsx` and `../refs/sing-box-dashboard/main/src/lib/{usbipProvider,usbInfo}.ts`

*(Note: IKEv2 status `SubscribeIKEv2Status` and `USBIPServerStatus.readOnly` do NOT exist in sing-box 1.14; they were introduced in 1.15.)*

---

## 1. OpenConnect Endpoints

### RPCs
- `SubscribeOpenConnectStatus(Empty) -> stream OpenConnectStatusUpdate { endpoints[] }`
- `SubmitOpenConnectAuthResponse(OpenConnectAuthResponseSubmission) -> Empty`
- `CancelOpenConnectAuthChallenge(OpenConnectAuthChallengeCancel { endpointTag, challengeID }) -> Empty`

### Exact `state` Values
Must use the exact state strings from real sing-box (with `stateText` localized via `accept-language`):
- `"connecting"`
- `"auth-pending"`
- `"connected"`
- `"error"`

### Interactive State Machine & Seeded Endpoints
- **Connected Endpoint** (in `full` scenario):
  - `state: "connected"`, populated `OpenConnectTunnelInfo { server, flavor, transport, ipv4[], ipv6[], dns[], mtu, connectedSince }` (`connectedSince` in Unix seconds).
- **Auth-Pending Endpoints** (in `auth-challenges` scenario or triggered via `/_mock/events/openconnect/{tag}/challenge`):
  - **Form Challenge** (`OpenConnectAuthForm`):
    - Multi-field form supporting all 3 real field kinds: `"text"`, `"password"`, `"select"` (with `options[{ value, label }]`).
    - Every field MUST have a unique non-empty **`submissionKey`**; `SubmitOpenConnectAuthResponse` reads submitted form values from `OpenConnectAuthFormResponse.values` keyed by `submissionKey` (not `field.name`).
    - Supports multi-step login (e.g., Step 1: username/password/group → Step 2: MFA/OTP code).
    - **Fresh `challenge.id` requirement:** On **both** multi-step transitions AND invalid-credential retries (e.g., password `"wrong"` or OTP `"000000"`), the server MUST emit a **new `authChallenge.id`** (with a non-empty `error` message on retry). `sing-box-dashboard` keys its auth form by `authChallenge.id` and remains stuck in its `"Verifying"` spinner until the ID changes.
    - Any valid submission transitions to `"connecting"` → `"connected"` with populated `tunnelInfo`.
  - **Browser SSO Challenge** (`OpenConnectBrowserRequest`):
    - Populates `url`, `finalURL`, `cookieNames[]`, `earlyCookieNames[]`, `headerNames[]`, `callbackURLPrefixes[]`, `cacheID`.
    - Submitting `OpenConnectBrowserResult` (`cookies`, `headers`, `finalURL`) resolves the challenge and transitions to `"connected"`.
    - *(Note: In a regular web browser, `sing-box-dashboard` displays `"Browser SSO requires the native desktop application"`; interactive Continue/Cancel testing works via desktop host, `sing-box api` CLI, or direct RPC tests.)*
- **Cancel Handling (`CancelOpenConnectAuthChallenge`)**:
  - Validates `endpointTag` and matching `challengeID` (returns `NOT_FOUND`/`INVALID_ARGUMENT` on mismatch).
  - Clears `authChallenge`, transitions endpoint to `state: "error"` with a descriptive `error` (e.g., `"authentication cancelled"`), and broadcasts `OpenConnectStatusUpdate`.

---

## 2. OpenVPN Endpoints

### RPCs
- `SubscribeOpenVPNStatus(Empty) -> stream OpenVPNStatusUpdate { endpoints[] }`
- `SubmitOpenVPNChallengeResponse(OpenVPNChallengeSubmission) -> Empty`
- `CancelOpenVPNChallenge(OpenVPNChallengeCancel { endpointTag, challengeID }) -> Empty`

### Exact `state` Values
Must use the exact state strings from real sing-box (with `stateText` localized via `accept-language`):
- `"connecting"`
- `"auth-pending"`
- `"connected"`
- `"error"`

### Exact `OpenVPNChallenge.kind` Values
Must support all 4 real challenge kinds:
- `"credentials"` — username + password prompt (plus optional secret field when `secretMessage` is non-empty; `echo` controls input masking)
- `"secret"` — OTP / dynamic challenge prompt (`secretMessage`, `echo`, optional `deadline` in Unix seconds)
- `"open-url"` — browser/webauth URL prompt (`url` MUST start with `http://` or `https://` for `"Open auth URL"` to render, optional `deadline` in Unix seconds)
- `"message"` — informational confirmation/prompt (`message`, used by CLI and non-web clients; note `sing-box-dashboard` only renders interactive auth cards for `"credentials"`, `"secret"`, and `"open-url"`)

### Interactive State Machine & Seeded Endpoints
- **Connected Endpoint** (in `full` scenario):
  - `state: "connected"`, populated `OpenVPNTunnelInfo { server, network, cipher, ipv4[], ipv6[], dns[], mtu, connectedSince }` (`connectedSince` in Unix seconds).
- **Auth-Pending Endpoint** (in `auth-challenges` scenario or triggered via `/_mock/events/openvpn/{tag}/challenge`):
  - **Fresh `challenge.id` requirement:** On invalid submission (e.g., password `"wrong"` or secret `"000000"`), emit a **new `challenge.id`** with `previousError` populated so the dashboard exits its `"Verifying"` state and re-enables the form.
  - **`deadline` behavior:** When non-zero, `deadline` MUST be a future Unix-second timestamp (`sing-box-dashboard` disables all inputs and Submit once `deadline * 1000 <= now`). In `--static` mode, default `deadline` to `0` (no deadline) unless explicitly configured by a fixture/event so deterministic E2E tests do not time out.
  - Valid submission via `SubmitOpenVPNChallengeResponse` resolves the challenge and transitions `"connecting"` → `"connected"` with `tunnelInfo`.
  - `CancelOpenVPNChallenge` validates `endpointTag` + `challengeID`, clears the challenge, transitions to `state: "error"`, and broadcasts `OpenVPNStatusUpdate` (exercised by `sing-box api` CLI and direct RPC clients).

---

## 3. USB/IP Server Status & Dynamic Device Provider

### RPCs
- `SubscribeUSBIPServerStatus(Empty) -> stream USBIPServerStatusUpdate { servers[] }`
- `ProvideUSBDevices(stream USBProviderMessage) -> stream USBServerMessage` (bidirectional stream)

### Exact Enum Values
- `USBBackend`: `USB_BACKEND_UNSPECIFIED (0)`, `USB_BACKEND_LINUX_SYSFS (1)`, `USB_BACKEND_DYNAMIC (2)`, `USB_BACKEND_DARWIN_IOKIT (3)`, `USB_BACKEND_WINDOWS_VBOXUSB (4)`
- `USBDeviceState`: `USB_DEVICE_STATE_IDLE (0)`, `USB_DEVICE_STATE_ATTACHED (1)`, `USB_DEVICE_STATE_UNAVAILABLE (2)` *(note: there is no `UNSPECIFIED` enum value)*

### Exact Proto Entity Separation
- **`USBSharedDevice`** (reported inside `USBIPServerStatus.devices[]`): `{ busId, stableId, backend, state, descriptor }`
- **`USBDeviceDescriptor`** (nested inside `USBSharedDevice` and `USBDeviceAttach`): `{ deviceId, busNum, devNum, speed, vendorId, productId, bcdDevice, deviceClass, deviceSubClass, deviceProtocol, configurationValue, numConfigurations, interfaces[], serial, product }`
  - `speed` uses standard USB/IP speed integers (`1` = Low, `2` = Full, `3` = High, `4` = Wireless, `5` = Super, `6` = Super+).

### Behavioral Rules (1.14)
- **Seeded Server (`full` scenario)**:
  - Seeds at least one USB/IP server (e.g., `usbip-main`) with sample `USBSharedDevice` entries covering `IDLE`, `ATTACHED`, and `UNAVAILABLE` states and fully populated `USBDeviceDescriptor` fields (required for the dashboard's device detail drawer).
  - *(In 1.14, `USBIPServerStatus` has only `serverTag` and `devices`; there is no `readOnly` field.)*
- **`ProvideUSBDevices` (bidirectional)**:
  - Accepts `attach` (`USBDeviceAttach { serverTag, descriptor }`, where device identity is `descriptor.deviceId`):
    - Validates `serverTag` exists; otherwise sends `error` (`USBError { deviceId: descriptor.deviceId, message }`).
    - Assigns a unique virtual `busId`, adds a `USBSharedDevice` with matching `busId`, `stableId` (populated from `deviceId` or stable identifier), `backend: USB_BACKEND_DYNAMIC`, `state: USB_DEVICE_STATE_IDLE`, and the supplied `descriptor`.
    - Sends `ready` (`USBDeviceReady { deviceId: descriptor.deviceId, busId }`) and broadcasts an updated `USBIPServerStatusUpdate`.
    - **`busId` reconciliation requirement:** The `busId` in `USBDeviceReady` MUST identically match `USBSharedDevice.busId` in `SubscribeUSBIPServerStatus` so `sing-box-dashboard` reconciles the locally provided WebUSB row with the server row without creating duplicate entries.
  - Accepts `detach` (`USBDeviceDetach { deviceId }`):
    - Removes the dynamically attached device matching `deviceId` and broadcasts `USBIPServerStatusUpdate`.
  - On stream disconnect / EOF: automatically detaches all devices provided by that stream and broadcasts `USBIPServerStatusUpdate`.
  - Low-level USB URB kernel packet simulation (`USBURBRequest`/`USBURBResponse`/`USBIsoPacket`) is NOT required for standard dashboard testing; if a `USBURBResponse` is received unexpectedly, ignore it safely without crashing the stream.

---

## Verification Criteria

- `SubscribeOpenConnectStatus` and `SubscribeOpenVPNStatus` emit valid `state` strings, localized `stateText`, and Unix-second `connectedSince` / `deadline` timestamps.
- OpenConnect form fields carry unique `submissionKey`s; submitting invalid credentials to OpenConnect or OpenVPN emits a **new `challenge.id`** with error feedback (`error` / `previousError`); submitting valid credentials transitions to `"connected"` with `tunnelInfo`.
- Cancelling an active OpenConnect or OpenVPN challenge clears the challenge and transitions to `"error"`.
- `ProvideUSBDevices` `attach { serverTag, descriptor }` returns `USBDeviceReady { deviceId, busId }` whose `busId` matches the new `USBSharedDevice.busId` in `SubscribeUSBIPServerStatus`; `detach { deviceId }` or client disconnect removes it cleanly.
