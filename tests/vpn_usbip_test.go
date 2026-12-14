package tests

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestOpenConnectFormMultiStepRetryBrowserAndCancel(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{
		Scenario:  "auth-challenges",
		Static:    true,
		FastTests: true,
	})
	ctx := env.ctxWithMeta("", "en")

	ocStream, err := env.client.SubscribeOpenConnectStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeOpenConnectStatus: %v", err)
	}
	u0, err := ocStream.Recv()
	if err != nil || len(u0.GetEndpoints()) < 2 {
		t.Fatalf("initial OpenConnect endpoints = %d, %v", len(u0.GetEndpoints()), err)
	}

	ocForm := u0.GetEndpoints()[0]
	if ocForm.GetEndpointTag() != "oc-form" || ocForm.GetState() != "auth-pending" {
		t.Fatalf("unexpected oc-form: %+v", ocForm)
	}
	ch0 := ocForm.GetAuthChallenge()
	if ch0 == nil || ch0.GetForm() == nil || len(ch0.GetForm().GetFields()) != 3 {
		t.Fatalf("unexpected form fields: %+v", ch0)
	}
	seenKeys := map[string]bool{}
	for _, f := range ch0.GetForm().GetFields() {
		if f.GetSubmissionKey() == "" || seenKeys[f.GetSubmissionKey()] {
			t.Fatalf("missing or duplicate submissionKey: %+v", f)
		}
		seenKeys[f.GetSubmissionKey()] = true
	}

	// 1. Invalid password -> MUST emit a NEW challenge.id with error message
	if _, err := env.client.SubmitOpenConnectAuthResponse(ctx, &daemon.OpenConnectAuthResponseSubmission{
		EndpointTag: "oc-form",
		ChallengeID: ch0.GetId(),
		Response: &daemon.OpenConnectAuthResponseSubmission_Form{
			Form: &daemon.OpenConnectAuthFormResponse{
				Values: map[string]string{
					"group_list": "engineering",
					"username":   "alice",
					"password":   "wrong",
				},
			},
		},
	}); err != nil {
		t.Fatalf("SubmitOpenConnectAuthResponse(wrong): %v", err)
	}
	u1, _ := ocStream.Recv()
	ch1 := u1.GetEndpoints()[0].GetAuthChallenge()
	if ch1 == nil || ch1.GetId() == ch0.GetId() || ch1.GetError() == "" {
		t.Fatalf("expected new challenge.id with error on retry, old=%q new=%+v", ch0.GetId(), ch1)
	}

	// 2. Valid Step 1 -> advances to Step 2 MFA with NEW challenge.id
	if _, err := env.client.SubmitOpenConnectAuthResponse(ctx, &daemon.OpenConnectAuthResponseSubmission{
		EndpointTag: "oc-form",
		ChallengeID: ch1.GetId(),
		Response: &daemon.OpenConnectAuthResponseSubmission_Form{
			Form: &daemon.OpenConnectAuthFormResponse{
				Values: map[string]string{
					"group_list": "engineering",
					"username":   "alice",
					"password":   "secret123",
				},
			},
		},
	}); err != nil {
		t.Fatalf("SubmitOpenConnectAuthResponse(step1): %v", err)
	}
	u2, _ := ocStream.Recv()
	ch2 := u2.GetEndpoints()[0].GetAuthChallenge()
	if ch2 == nil || ch2.GetId() == ch1.GetId() || len(ch2.GetForm().GetFields()) != 1 || ch2.GetForm().GetFields()[0].GetSubmissionKey() != "otp_code" {
		t.Fatalf("expected Step 2 MFA challenge with new ID, got %+v", ch2)
	}

	// 3. Valid Step 2 -> connected with tunnelInfo (connectedSince in Unix seconds)
	if _, err := env.client.SubmitOpenConnectAuthResponse(ctx, &daemon.OpenConnectAuthResponseSubmission{
		EndpointTag: "oc-form",
		ChallengeID: ch2.GetId(),
		Response: &daemon.OpenConnectAuthResponseSubmission_Form{
			Form: &daemon.OpenConnectAuthFormResponse{
				Values: map[string]string{"otp_code": "123456"},
			},
		},
	}); err != nil {
		t.Fatalf("SubmitOpenConnectAuthResponse(step2): %v", err)
	}
	var connectedEP *daemon.OpenConnectEndpointStatus
	for i := 0; i < 4; i++ {
		ux, _ := ocStream.Recv()
		ep := ux.GetEndpoints()[0]
		if ep.GetState() == "connected" {
			connectedEP = ep
			break
		}
	}
	if connectedEP == nil || connectedEP.GetTunnelInfo() == nil || connectedEP.GetTunnelInfo().GetConnectedSince() <= 0 || connectedEP.GetTunnelInfo().GetConnectedSince() > 10_000_000_000 {
		t.Fatalf("expected connected OpenConnect with Unix-seconds tunnelInfo, got %+v", connectedEP)
	}

	// 4. Browser SSO endpoint: submit browser result -> connected
	ocSSO := u0.GetEndpoints()[1]
	if ocSSO.GetAuthChallenge().GetBrowser() == nil {
		t.Fatalf("expected oc-sso browser challenge")
	}
	if _, err := env.client.SubmitOpenConnectAuthResponse(ctx, &daemon.OpenConnectAuthResponseSubmission{
		EndpointTag: "oc-sso",
		ChallengeID: ocSSO.GetAuthChallenge().GetId(),
		Response: &daemon.OpenConnectAuthResponseSubmission_Browser{
			Browser: &daemon.OpenConnectBrowserResult{
				FinalURL: ocSSO.GetAuthChallenge().GetBrowser().GetFinalURL(),
				Cookies:  []*daemon.OpenConnectBrowserCookie{{Name: "webvpn", Value: "tok123"}},
			},
		},
	}); err != nil {
		t.Fatalf("SubmitOpenConnectAuthResponse(browser): %v", err)
	}
	for {
		ux, _ := ocStream.Recv()
		if ux.GetEndpoints()[1].GetState() == "connected" {
			break
		}
	}

	// 5. Re-trigger challenge via /_mock/events/openconnect/{tag}/challenge and cancel it -> error state
	hc := env.httpClient()
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/openconnect/oc-form/challenge", map[string]any{"kind": "form"}, nil)
	if code != http.StatusOK {
		t.Fatalf("POST openconnect challenge = %d", code)
	}
	var uPending *daemon.OpenConnectStatusUpdate
	for {
		ux, err := ocStream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if ux.GetEndpoints()[0].GetState() == "auth-pending" && ux.GetEndpoints()[0].GetAuthChallenge() != nil {
			uPending = ux
			break
		}
	}
	pendID := uPending.GetEndpoints()[0].GetAuthChallenge().GetId()
	if _, err := env.client.CancelOpenConnectAuthChallenge(ctx, &daemon.OpenConnectAuthChallengeCancel{
		EndpointTag: "oc-form",
		ChallengeID: pendID,
	}); err != nil {
		t.Fatalf("CancelOpenConnectAuthChallenge: %v", err)
	}
	uCanceled, err := ocStream.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if uCanceled.GetEndpoints()[0].GetState() != "error" || uCanceled.GetEndpoints()[0].GetAuthChallenge() != nil {
		t.Fatalf("expected error state after cancel, got %+v", uCanceled.GetEndpoints()[0])
	}
}

func TestOpenVPNAllKindsRetryDeadlineAndCancel(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{
		Scenario:  "auth-challenges",
		Static:    true,
		FastTests: true,
	})
	ctx := env.ctxWithMeta("", "en")
	hc := env.httpClient()

	ovStream, err := env.client.SubscribeOpenVPNStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeOpenVPNStatus: %v", err)
	}
	u0, err := ovStream.Recv()
	if err != nil || len(u0.GetEndpoints()) < 2 {
		t.Fatalf("initial OpenVPN endpoints = %d, %v", len(u0.GetEndpoints()), err)
	}

	cred := u0.GetEndpoints()[0]
	if cred.GetChallenge().GetKind() != "credentials" || cred.GetChallenge().GetDeadline() != 0 {
		t.Fatalf("in --static mode expected credentials with deadline=0, got %+v", cred.GetChallenge())
	}
	sso := u0.GetEndpoints()[1]
	if sso.GetChallenge().GetKind() != "open-url" || !strings.HasPrefix(sso.GetChallenge().GetUrl(), "https://") {
		t.Fatalf("expected open-url with https:// URL, got %+v", sso.GetChallenge())
	}

	// Invalid credentials -> new challenge.id + previousError
	if _, err := env.client.SubmitOpenVPNChallengeResponse(ctx, &daemon.OpenVPNChallengeSubmission{
		EndpointTag: "ovpn-cred",
		ChallengeID: cred.GetChallenge().GetId(),
		Username:    "alice",
		Password:    "wrong",
	}); err != nil {
		t.Fatal(err)
	}
	u1, _ := ovStream.Recv()
	ch1 := u1.GetEndpoints()[0].GetChallenge()
	if ch1 == nil || ch1.GetId() == cred.GetChallenge().GetId() || ch1.GetPreviousError() == "" {
		t.Fatalf("expected new challenge.id and previousError on retry, got %+v", ch1)
	}

	// Valid credentials -> connected with tunnelInfo
	if _, err := env.client.SubmitOpenVPNChallengeResponse(ctx, &daemon.OpenVPNChallengeSubmission{
		EndpointTag: "ovpn-cred",
		ChallengeID: ch1.GetId(),
		Username:    "alice",
		Password:    "goodpass",
		Secret:      "654321",
	}); err != nil {
		t.Fatal(err)
	}
	for {
		ux, _ := ovStream.Recv()
		if ux.GetEndpoints()[0].GetState() == "connected" {
			ti := ux.GetEndpoints()[0].GetTunnelInfo()
			if ti == nil || ti.GetConnectedSince() <= 0 || ti.GetConnectedSince() > 10_000_000_000 {
				t.Fatalf("invalid OpenVPN tunnelInfo: %+v", ti)
			}
			break
		}
	}

	// Trigger "secret" with deadline and "message" kinds, then cancel
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/openvpn/ovpn-cred/challenge", map[string]any{
		"kind":            "secret",
		"deadlineSeconds": 120,
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("trigger secret challenge = %d", code)
	}
	var secCh *daemon.OpenVPNChallenge
	for {
		uSec, err := ovStream.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if ch := uSec.GetEndpoints()[0].GetChallenge(); ch != nil && ch.GetKind() == "secret" {
			secCh = ch
			break
		}
	}
	if secCh.GetDeadline() <= time.Now().Unix() {
		t.Fatalf("expected secret with future deadline, got %+v", secCh)
	}

	code, _ = doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/openvpn/ovpn-cred/challenge", map[string]any{
		"kind": "message",
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("trigger message challenge = %d", code)
	}
	uMsg, _ := ovStream.Recv()
	msgCh := uMsg.GetEndpoints()[0].GetChallenge()
	if msgCh.GetKind() != "message" || msgCh.GetMessage() == "" {
		t.Fatalf("expected message challenge, got %+v", msgCh)
	}

	if _, err := env.client.CancelOpenVPNChallenge(ctx, &daemon.OpenVPNChallengeCancel{
		EndpointTag: "ovpn-cred",
		ChallengeID: msgCh.GetId(),
	}); err != nil {
		t.Fatal(err)
	}
	uCanc, _ := ovStream.Recv()
	if uCanc.GetEndpoints()[0].GetState() != "error" || uCanc.GetEndpoints()[0].GetChallenge() != nil {
		t.Fatalf("expected error state after OpenVPN cancel, got %+v", uCanc.GetEndpoints()[0])
	}
}

func TestUSBIPStatusAndProvideUSBDevicesReconciliationAndDisconnect(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true})
	ctx := env.ctxWithMeta("", "")

	sub, err := env.client.SubscribeUSBIPServerStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeUSBIPServerStatus: %v", err)
	}
	u0, err := sub.Recv()
	if err != nil || len(u0.GetServers()) != 2 {
		t.Fatalf("unexpected initial USBIP servers (want 2): %+v, %v", u0, err)
	}
	var dynSrv, statSrv *daemon.USBIPServerStatus
	for _, srv := range u0.GetServers() {
		switch srv.GetServerTag() {
		case "usbip-dynamic":
			dynSrv = srv
		case "usbip-static":
			statSrv = srv
		}
	}
	if dynSrv == nil || dynSrv.GetReadOnly() || len(dynSrv.GetDevices()) < 3 {
		t.Fatalf("unexpected usbip-dynamic server: %+v", dynSrv)
	}
	if statSrv == nil || !statSrv.GetReadOnly() || len(statSrv.GetDevices()) < 2 {
		t.Fatalf("unexpected usbip-static server: %+v", statSrv)
	}
	initialDevCount := len(dynSrv.GetDevices())

	// Bidi ProvideUSBDevices over WebSocket (browser WebUSB flow)
	ws := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/ProvideUSBDevices", nil, false)

	// Attach unknown serverTag -> USBError
	_ = ws.Send(&daemon.USBProviderMessage{
		Message: &daemon.USBProviderMessage_Attach{Attach: &daemon.USBDeviceAttach{
			ServerTag: "missing-usbip",
			Descriptor_: &daemon.USBDeviceDescriptor{
				DeviceId: "webusb-1",
			},
		}},
	})
	var errResp daemon.USBServerMessage
	ws.ExpectNextData(&errResp)
	if errResp.GetError() == nil || errResp.GetError().GetDeviceId() != "webusb-1" {
		t.Fatalf("expected USBError for unknown serverTag, got %+v", &errResp)
	}

	// Attach on readOnly: true server -> USBError
	_ = ws.Send(&daemon.USBProviderMessage{
		Message: &daemon.USBProviderMessage_Attach{Attach: &daemon.USBDeviceAttach{
			ServerTag: "usbip-static",
			Descriptor_: &daemon.USBDeviceDescriptor{
				DeviceId: "webusb-ro",
			},
		}},
	})
	var roErrResp daemon.USBServerMessage
	ws.ExpectNextData(&roErrResp)
	if roErrResp.GetError() == nil || roErrResp.GetError().GetDeviceId() != "webusb-ro" || !strings.Contains(roErrResp.GetError().GetMessage(), "read-only") {
		t.Fatalf("expected USBError for readOnly serverTag, got %+v", &roErrResp)
	}

	// Attach valid device on usbip-dynamic -> USBDeviceReady { deviceId, busId } reconciling identically with SubscribeUSBIPServerStatus
	_ = ws.Send(&daemon.USBProviderMessage{
		Message: &daemon.USBProviderMessage_Attach{Attach: &daemon.USBDeviceAttach{
			ServerTag: "usbip-dynamic",
			Descriptor_: &daemon.USBDeviceDescriptor{
				DeviceId:  "webusb-2",
				VendorId:  0x1209,
				ProductId: 0x0001,
				Speed:     3,
				Product:   "Mock WebUSB Device",
			},
		}},
	})
	var readyResp daemon.USBServerMessage
	ws.ExpectNextData(&readyResp)
	if readyResp.GetReady() == nil || readyResp.GetReady().GetDeviceId() != "webusb-2" || readyResp.GetReady().GetBusId() == "" {
		t.Fatalf("expected USBDeviceReady, got %+v", &readyResp)
	}
	assignedBusID := readyResp.GetReady().GetBusId()

	u1, err := sub.Recv()
	if err != nil {
		t.Fatal(err)
	}
	var matched *daemon.USBSharedDevice
	for _, d := range u1.GetServers()[0].GetDevices() {
		if d.GetBusId() == assignedBusID {
			matched = d
			break
		}
	}
	if matched == nil || matched.GetBackend() != daemon.USBBackend_USB_BACKEND_DYNAMIC || matched.GetDescriptor_().GetProduct() != "Mock WebUSB Device" {
		t.Fatalf("attached device not reconciled in SubscribeUSBIPServerStatus (want busId=%q): %+v", assignedBusID, u1.GetServers()[0].GetDevices())
	}

	// Attach a second device, detach the first explicitly, then close WS abruptly to confirm auto-detach
	_ = ws.Send(&daemon.USBProviderMessage{
		Message: &daemon.USBProviderMessage_Attach{Attach: &daemon.USBDeviceAttach{
			ServerTag: "usbip-dynamic",
			Descriptor_: &daemon.USBDeviceDescriptor{
				DeviceId: "webusb-3",
				Product:  "Second Mock USB",
			},
		}},
	})
	var ready3 daemon.USBServerMessage
	ws.ExpectNextData(&ready3)
	_, _ = sub.Recv() // attach webusb-3

	_ = ws.Send(&daemon.USBProviderMessage{
		Message: &daemon.USBProviderMessage_Detach{Detach: &daemon.USBDeviceDetach{DeviceId: "webusb-2"}},
	})
	uAfterDetach, err := sub.Recv()
	if err != nil {
		t.Fatal(err)
	}
	if len(uAfterDetach.GetServers()[0].GetDevices()) != initialDevCount+1 {
		t.Fatalf("after detach webusb-2 count = %d, want %d", len(uAfterDetach.GetServers()[0].GetDevices()), initialDevCount+1)
	}

	// Abrupt WS disconnect removes remaining webusb-3 automatically
	ws.CloseNow()
	for {
		uAfterClose, err := sub.Recv()
		if err != nil {
			t.Fatal(err)
		}
		if len(uAfterClose.GetServers()[0].GetDevices()) == initialDevCount {
			break
		}
	}
}

func TestIKEv2StatusAndControlTransitions(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true})
	ctx := env.ctxWithMeta("", "en")
	hc := env.httpClient()

	sub, err := env.client.SubscribeIKEv2Status(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeIKEv2Status: %v", err)
	}
	u0, err := sub.Recv()
	if err != nil || len(u0.GetEndpoints()) != 1 {
		t.Fatalf("initial IKEv2 status = %+v, %v", u0, err)
	}
	ep0 := u0.GetEndpoints()[0]
	if ep0.GetEndpointTag() != "ikev2-corp" || ep0.GetState() != "connected" || ep0.GetStateText() != "Connected" || ep0.GetTunnelInfo() == nil {
		t.Fatalf("unexpected initial IKEv2 endpoint: %+v", ep0)
	}
	if ep0.GetTunnelInfo().GetConnectedSince() > 10_000_000_000 || ep0.GetTunnelInfo().GetMtu() == 0 {
		t.Fatalf("unexpected IKEv2 tunnelInfo: %+v", ep0.GetTunnelInfo())
	}

	// Unknown tag -> 404, invalid state -> 400
	code404, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/ikev2/missing-ikev2/state", map[string]any{"state": "error"}, nil)
	if code404 != http.StatusNotFound {
		t.Fatalf("unknown ikev2 tag status = %d, want 404", code404)
	}
	code400, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/ikev2/ikev2-corp/state", map[string]any{"state": "invalid-state"}, nil)
	if code400 != http.StatusBadRequest {
		t.Fatalf("invalid ikev2 state status = %d, want 400", code400)
	}

	// Transition to connecting -> error (with error + lastError) -> connected
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/ikev2/ikev2-corp/state", map[string]any{"state": "connecting"}, nil)
	if code != http.StatusOK {
		t.Fatalf("POST connecting = %d", code)
	}
	uConn, err := sub.Recv()
	if err != nil || uConn.GetEndpoints()[0].GetState() != "connecting" || uConn.GetEndpoints()[0].GetStateText() != "Connecting" {
		t.Fatalf("expected connecting state: %+v, %v", uConn, err)
	}

	code, _ = doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/ikev2/ikev2-corp/state", map[string]any{
		"state":     "error",
		"error":     "SA expired",
		"lastError": "rekey timeout",
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("POST error = %d", code)
	}
	uErr, err := sub.Recv()
	if err != nil || uErr.GetEndpoints()[0].GetState() != "error" || uErr.GetEndpoints()[0].GetError() != "SA expired" || uErr.GetEndpoints()[0].GetLastError() != "rekey timeout" {
		t.Fatalf("expected error state with error & lastError: %+v, %v", uErr, err)
	}

	code, _ = doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/ikev2/ikev2-corp/state", map[string]any{"state": "connected"}, nil)
	if code != http.StatusOK {
		t.Fatalf("POST connected = %d", code)
	}
	uBack, err := sub.Recv()
	if err != nil || uBack.GetEndpoints()[0].GetState() != "connected" || uBack.GetEndpoints()[0].GetTunnelInfo() == nil || uBack.GetEndpoints()[0].GetError() != "" {
		t.Fatalf("expected restored connected state: %+v, %v", uBack, err)
	}
}
