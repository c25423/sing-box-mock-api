package tests

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestTailscaleStatusExitNodeLogoutPingAndCertificate(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true})
	ctx := env.ctxWithMeta("", "en")
	hc := env.httpClient()

	tsStream, err := env.client.SubscribeTailscaleStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeTailscaleStatus: %v", err)
	}
	notifStream, err := env.client.SubscribeNotifications(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeNotifications: %v", err)
	}

	upd0, err := tsStream.Recv()
	if err != nil || len(upd0.GetEndpoints()) != 2 {
		t.Fatalf("initial Tailscale endpoints = %v, %v", len(upd0.GetEndpoints()), err)
	}
	tsMain := upd0.GetEndpoints()[0]
	if tsMain.GetEndpointTag() != "ts-main" || tsMain.GetKeyAuth() || tsMain.GetWaitingFileCount() != 3 || tsMain.GetUnreadFileCount() != 2 {
		t.Fatalf("unexpected ts-main: tag=%s keyAuth=%v waiting=%d unread=%d", tsMain.GetEndpointTag(), tsMain.GetKeyAuth(), tsMain.GetWaitingFileCount(), tsMain.GetUnreadFileCount())
	}
	if tsMain.GetSelf() == nil || !strings.HasSuffix(tsMain.GetSelf().GetDnsName(), ".") {
		t.Fatalf("self dnsName must end with trailing dot: %+v", tsMain.GetSelf())
	}
	if tsMain.GetExitNode() == nil {
		t.Fatalf("expected initial exitNode set on ts-main")
	}

	// Clear exit node -> immediately broadcasts
	if _, err := env.client.SetTailscaleExitNode(ctx, &daemon.SetTailscaleExitNodeRequest{EndpointTag: "ts-main", StableID: ""}); err != nil {
		t.Fatalf("clear exit node: %v", err)
	}
	upd1, err := tsStream.Recv()
	if err != nil || upd1.GetEndpoints()[0].GetExitNode() != nil {
		t.Fatalf("expected cleared exitNode: %v, %v", upd1.GetEndpoints()[0].GetExitNode(), err)
	}

	// Re-set exit node
	if _, err := env.client.SetTailscaleExitNode(ctx, &daemon.SetTailscaleExitNodeRequest{EndpointTag: "ts-main", StableID: "peer-tokyo-exit"}); err != nil {
		t.Fatalf("set exit node: %v", err)
	}
	upd2, err := tsStream.Recv()
	if err != nil || upd2.GetEndpoints()[0].GetExitNode().GetStableID() != "peer-tokyo-exit" {
		t.Fatalf("expected peer-tokyo-exit active: %+v, %v", upd2.GetEndpoints()[0].GetExitNode(), err)
	}

	// Ping online peer: DERP -> direct
	pingStream, err := env.client.StartTailscalePing(ctx, &daemon.TailscalePingRequest{
		EndpointTag: "ts-main",
		PeerIP:      "100.64.0.10",
	})
	if err != nil {
		t.Fatalf("StartTailscalePing: %v", err)
	}
	var sawDERP, sawDirect bool
	for i := 0; i < 4; i++ {
		pr, err := pingStream.Recv()
		if err != nil {
			t.Fatalf("pingStream.Recv: %v", err)
		}
		if !pr.GetIsDirect() && pr.GetDerpRegionCode() != "" {
			sawDERP = true
		}
		if pr.GetIsDirect() && pr.GetEndpoint() != "" {
			sawDirect = true
		}
	}
	if !sawDERP || !sawDirect {
		t.Fatalf("expected DERP (%v) -> direct (%v) upgrade", sawDERP, sawDirect)
	}

	// Ping offline peer -> non-empty error
	offPing, err := env.client.StartTailscalePing(ctx, &daemon.TailscalePingRequest{
		EndpointTag: "ts-main",
		PeerIP:      "100.64.0.12",
	})
	if err != nil {
		t.Fatalf("StartTailscalePing(offline): %v", err)
	}
	offResp, err := offPing.Recv()
	if err != nil || offResp.GetError() == "" {
		t.Fatalf("expected offline ping timeout error, got %+v, %v", offResp, err)
	}

	// GetTailscaleCertificate -> valid parseable X.509 PEM matching domain & validity
	certResp, err := env.client.GetTailscaleCertificate(ctx, &daemon.TailscaleCertificateRequest{
		EndpointTag:        "ts-main",
		Domain:             "workstation.tail12345.ts.net",
		MinValiditySeconds: 86400 * 120,
	})
	if err != nil {
		t.Fatalf("GetTailscaleCertificate: %v", err)
	}
	certBlk, _ := pem.Decode(certResp.GetCertificatePEM())
	keyBlk, _ := pem.Decode(certResp.GetPrivateKeyPEM())
	if certBlk == nil || keyBlk == nil {
		t.Fatalf("invalid PEM returned from GetTailscaleCertificate")
	}
	x509Cert, err := x509.ParseCertificate(certBlk.Bytes)
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if _, err := x509.ParseECPrivateKey(keyBlk.Bytes); err != nil {
		t.Fatalf("ParseECPrivateKey: %v", err)
	}
	if x509Cert.Subject.CommonName != "workstation.tail12345.ts.net" {
		t.Fatalf("cert CN = %q", x509Cert.Subject.CommonName)
	}
	if time.Until(x509Cert.NotAfter) < 119*24*time.Hour {
		t.Fatalf("cert validity too short: %v", x509Cert.NotAfter)
	}

	// TailscaleLogout -> NeedsLogin + http(s):// authURL + typeID 10 notification
	if _, err := env.client.TailscaleLogout(ctx, &daemon.TailscaleLogoutRequest{EndpointTag: "ts-main"}); err != nil {
		t.Fatalf("TailscaleLogout: %v", err)
	}
	upd3, err := tsStream.Recv()
	if err != nil {
		t.Fatalf("tsStream.Recv after logout: %v", err)
	}
	loggedOut := upd3.GetEndpoints()[0]
	if loggedOut.GetBackendState() != "NeedsLogin" || !strings.HasPrefix(loggedOut.GetAuthURL(), "https://") || len(loggedOut.GetUserGroups()) != 0 {
		t.Fatalf("unexpected logout state: %+v", loggedOut)
	}
	nev, err := notifStream.Recv()
	if err != nil || nev.GetSend().GetTypeID() != 10 || nev.GetSend().GetOpenURL() != loggedOut.GetAuthURL() {
		t.Fatalf("expected typeID 10 auth notification, got %+v, %v", nev, err)
	}

	// Transitioning back to Running via /_mock/events/tailscale/{tag}/state clears authURL
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/tailscale/ts-main/state", map[string]any{"backendState": "Running"}, nil)
	if code != http.StatusOK {
		t.Fatalf("tailscale state Running = %d", code)
	}
	upd4, err := tsStream.Recv()
	if err != nil {
		t.Fatalf("tsStream.Recv after Running: %v", err)
	}
	if upd4.GetEndpoints()[0].GetBackendState() != "Running" || upd4.GetEndpoints()[0].GetAuthURL() != "" {
		t.Fatalf("expected Running with empty authURL: %+v", upd4.GetEndpoints()[0])
	}
}

func TestTailscaleSSHSessionNativeAndWebSocket(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true})
	ctx := env.ctxWithMeta("", "")

	// 1. Native gRPC bidi stream: banner -> ready -> commands -> resize -> streaming ping + Ctrl+C -> exit
	stream, err := env.client.StartTailscaleSSHSession(ctx)
	if err != nil {
		t.Fatalf("StartTailscaleSSHSession: %v", err)
	}
	if err := stream.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Start{Start: &daemon.TailscaleSSHStart{
			EndpointTag:  "ts-main",
			PeerAddress:  "100.64.0.10",
			Username:     "alice",
			TerminalType: "xterm-256color",
			Columns:      80,
			Rows:         24,
		}},
	}); err != nil {
		t.Fatal(err)
	}

	m1, err := stream.Recv()
	if err != nil || m1.GetAuthBanner() == nil {
		t.Fatalf("expected AuthBanner, got %+v, %v", m1, err)
	}
	m2, err := stream.Recv()
	if err != nil || m2.GetReady() == nil {
		t.Fatalf("expected Ready, got %+v, %v", m2, err)
	}

	readUntil := func(substr string) string {
		var acc strings.Builder
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			msg, err := stream.Recv()
			if err != nil {
				t.Fatalf("SSH Recv waiting for %q (got %q): %v", substr, acc.String(), err)
			}
			if out := msg.GetOutput(); out != nil {
				acc.Write(out.GetData())
				if strings.Contains(acc.String(), substr) {
					return acc.String()
				}
			}
		}
		t.Fatalf("timed out waiting for %q, got %q", substr, acc.String())
		return ""
	}
	readUntil("alice@tokyo-exit:~$ ")

	// Resize -> stty size
	_ = stream.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Resize{Resize: &daemon.TailscaleSSHResize{
			Columns: 132,
			Rows:    42,
		}},
	})
	_ = stream.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Input{Input: &daemon.TailscaleSSHInput{Data: []byte("stty size\r")}},
	})
	readUntil("42 132")

	// Start streaming ping -> interrupt with Ctrl+C
	_ = stream.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Input{Input: &daemon.TailscaleSSHInput{Data: []byte("ping 100.64.0.1\r")}},
	})
	readUntil("icmp_seq=1")
	_ = stream.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Input{Input: &daemon.TailscaleSSHInput{Data: []byte{0x03}}},
	})
	readUntil("^C")

	// Exit with code 0
	_ = stream.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Input{Input: &daemon.TailscaleSSHInput{Data: []byte("exit 0\r")}},
	})
	for {
		msg, err := stream.Recv()
		if err != nil {
			t.Fatalf("Recv waiting for Exit: %v", err)
		}
		if ex := msg.GetExit(); ex != nil {
			if ex.GetExitCode() != 0 {
				t.Fatalf("exit code = %d, want 0", ex.GetExitCode())
			}
			break
		}
	}

	// 2. WebSocket transport: offline peer returns TailscaleSSHError + grpc-status 0 trailer,
	//    and online peer completes full command + exit over grpc-websockets framing
	wsErr := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/StartTailscaleSSHSession", nil, false)
	_ = wsErr.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Start{Start: &daemon.TailscaleSSHStart{
			EndpointTag: "ts-main",
			PeerAddress: "100.64.0.12", // offline peer
		}},
	})
	var errMsg daemon.TailscaleSSHServerMessage
	wsErr.ExpectNextData(&errMsg)
	if errMsg.GetError() == nil {
		t.Fatalf("expected TailscaleSSHError for offline peer, got %+v", &errMsg)
	}
	wsErr.ExpectTrailerStatus(0)
	wsErr.Close()

	wsOK := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/StartTailscaleSSHSession", nil, false)
	_ = wsOK.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Start{Start: &daemon.TailscaleSSHStart{
			EndpointTag: "ts-main",
			PeerAddress: "100.64.0.10",
			Username:    "bob",
		}},
	})
	var sm daemon.TailscaleSSHServerMessage
	wsOK.ExpectNextData(&sm) // AuthBanner
	wsOK.ExpectNextData(&sm) // Ready
	wsOK.ExpectNextData(&sm) // Prompt
	_ = wsOK.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Input{Input: &daemon.TailscaleSSHInput{Data: []byte("whoami\rexit 0\r")}},
	})
	var gotWhoami, gotExit bool
	for !gotExit {
		var m daemon.TailscaleSSHServerMessage
		wsOK.ExpectNextData(&m)
		if out := m.GetOutput(); out != nil && strings.Contains(string(out.GetData()), "bob") {
			gotWhoami = true
		}
		if ex := m.GetExit(); ex != nil && ex.GetExitCode() == 0 {
			gotExit = true
		}
	}
	if !gotWhoami {
		t.Fatalf("did not observe whoami output over WebSocket")
	}
	wsOK.ExpectTrailerStatus(0)
	wsOK.Close()
}

func TestTaildropInboxDownloadDeleteCancelAndSendOverWebSocket(t *testing.T) {
	// Include a 0-byte file via fixture to verify exact size contract on empty files too
	fixture, err := state.ParseFixtureJSON([]byte(`{
		"tailscale": [{
			"endpointTag": "ts-main",
			"backendState": "Running",
			"canShareFiles": true,
			"userGroups": [{
				"userID": 1001,
				"loginName": "alice@example.com",
				"peers": [{
					"hostName": "macbook-pro",
					"stableID": "peer-macbook-pro",
					"tailscaleIPs": ["100.64.0.11"],
					"online": true,
					"canReceiveFiles": true
				}]
			}],
			"files": [
				{"name": "hello.txt", "senderName": "macbook-pro", "content": "Hello Taildrop!"},
				{"name": "empty.bin", "senderName": "macbook-pro", "size": 0}
			],
			"unreadFileCount": 2
		}]
	}`))
	if err != nil {
		t.Fatalf("ParseFixtureJSON: %v", err)
	}

	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true, Fixture: fixture})
	ctx := env.ctxWithMeta("", "")
	hc := env.httpClient()

	tsStream, err := env.client.SubscribeTailscaleStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	inboxStream, err := env.client.SubscribeTaildropInbox(ctx, &daemon.SubscribeTaildropInboxRequest{EndpointTag: "ts-main"})
	if err != nil {
		t.Fatal(err)
	}
	notifStream, err := env.client.SubscribeNotifications(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatal(err)
	}

	ts0, _ := tsStream.Recv()
	in0, _ := inboxStream.Recv()
	if ts0.GetEndpoints()[0].GetWaitingFileCount() != 2 || ts0.GetEndpoints()[0].GetUnreadFileCount() != 2 || len(in0.GetFiles()) != 2 {
		t.Fatalf("unexpected initial counts: ts=%+v inbox=%+v", ts0.GetEndpoints()[0], in0)
	}

	// MarkTaildropInboxRead -> unreadFileCount = 0 in SubscribeTailscaleStatus
	if _, err := env.client.MarkTaildropInboxRead(ctx, &daemon.MarkTaildropInboxReadRequest{EndpointTag: "ts-main"}); err != nil {
		t.Fatal(err)
	}
	ts1, _ := tsStream.Recv()
	if ts1.GetEndpoints()[0].GetUnreadFileCount() != 0 {
		t.Fatalf("unreadFileCount = %d, want 0", ts1.GetEndpoints()[0].GetUnreadFileCount())
	}

	// DownloadTaildropFile: exact size chunk + exact data bytes (and 0-byte file!)
	for _, tc := range []struct {
		name string
		want []byte
	}{
		{"hello.txt", []byte("Hello Taildrop!")},
		{"empty.bin", []byte{}},
	} {
		dl, err := env.client.DownloadTaildropFile(ctx, &daemon.DownloadTaildropFileRequest{
			EndpointTag: "ts-main",
			Name:        tc.name,
		})
		if err != nil {
			t.Fatalf("DownloadTaildropFile(%s): %v", tc.name, err)
		}
		meta, err := dl.Recv()
		if err != nil || meta.GetSize() != int64(len(tc.want)) || len(meta.GetData()) != 0 {
			t.Fatalf("DownloadTaildropFile(%s) first chunk = %+v, %v", tc.name, meta, err)
		}
		var buf bytes.Buffer
		for {
			chunk, err := dl.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatalf("DownloadTaildropFile(%s) chunk recv: %v", tc.name, err)
			}
			buf.Write(chunk.GetData())
		}
		if !bytes.Equal(buf.Bytes(), tc.want) {
			t.Fatalf("downloaded %s = %q, want %q", tc.name, buf.Bytes(), tc.want)
		}
	}

	// DeleteTaildropFile -> decrements waitingFileCount and updates both inbox and status
	if _, err := env.client.DeleteTaildropFile(ctx, &daemon.DeleteTaildropFileRequest{
		EndpointTag: "ts-main",
		Name:        "empty.bin",
	}); err != nil {
		t.Fatal(err)
	}
	in1, _ := inboxStream.Recv()
	ts2, _ := tsStream.Recv()
	if len(in1.GetFiles()) != 1 || ts2.GetEndpoints()[0].GetWaitingFileCount() != 1 {
		t.Fatalf("after delete: inbox=%d waiting=%d", len(in1.GetFiles()), ts2.GetEndpoints()[0].GetWaitingFileCount())
	}

	// Trigger incoming Taildrop -> receivingFileCount == 1 + typeID 11 notif -> CancelTaildropReceiving -> NotificationCancel
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/taildrop/ts-main/incoming", map[string]any{
		"name":       "archive.tar.gz",
		"size":       65536,
		"senderID":   "peer-macbook-pro",
		"senderName": "macbook-pro",
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("incoming taildrop status = %d", code)
	}
	in2, _ := inboxStream.Recv()
	ts3, _ := tsStream.Recv()
	nSend, _ := notifStream.Recv()
	if len(in2.GetReceiving()) != 1 || ts3.GetEndpoints()[0].GetReceivingFileCount() != 1 || nSend.GetSend().GetTypeID() != 11 {
		t.Fatalf("unexpected incoming state: rec=%d tsRec=%d notif=%+v", len(in2.GetReceiving()), ts3.GetEndpoints()[0].GetReceivingFileCount(), nSend)
	}

	if _, err := env.client.CancelTaildropReceiving(ctx, &daemon.CancelTaildropReceivingRequest{
		EndpointTag: "ts-main",
		SenderID:    "peer-macbook-pro",
		Name:        "archive.tar.gz",
	}); err != nil {
		t.Fatal(err)
	}
	nCancel, _ := notifStream.Recv()
	in3, _ := inboxStream.Recv()
	ts4, _ := tsStream.Recv()
	if nCancel.GetCancel() == nil || nCancel.GetCancel().GetTypeID() != 11 || len(in3.GetReceiving()) != 0 || ts4.GetEndpoints()[0].GetReceivingFileCount() != 0 {
		t.Fatalf("unexpected cancel state: cancel=%+v rec=%d tsRec=%d", nCancel, len(in3.GetReceiving()), ts4.GetEndpoints()[0].GetReceivingFileCount())
	}

	// SendTaildropFiles over WebSocket WITHOUT client 0x01 half-close (dashboard flow):
	// Server must emit FileCompleted=true and close stream with grpc-status 0 immediately after last fileDone!
	payload := bytes.Repeat([]byte("Z"), 2048)
	wsNoHalfClose := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/SendTaildropFiles", nil, false)
	_ = wsNoHalfClose.Send(&daemon.TaildropSendClientMessage{
		Message: &daemon.TaildropSendClientMessage_Start{Start: &daemon.TaildropSendStart{
			EndpointTag:  "ts-main",
			PeerStableID: "peer-macbook-pro",
			Files: []*daemon.TaildropOutgoingFile{
				{Name: "upload.bin", Size: int64(len(payload))},
			},
		}},
	})
	_ = wsNoHalfClose.Send(&daemon.TaildropSendClientMessage{
		Message: &daemon.TaildropSendClientMessage_Chunk{Chunk: &daemon.TaildropFileChunk{Data: payload}},
	})
	_ = wsNoHalfClose.Send(&daemon.TaildropSendClientMessage{
		Message: &daemon.TaildropSendClientMessage_FileDone{FileDone: &daemon.TaildropFileDone{}},
	})
	// Intentionally DO NOT call SendHalfClose()!
	var sawCompleted bool
	for {
		f, err := wsNoHalfClose.ReadNext()
		if err != nil {
			t.Fatalf("SendTaildropFiles(no-half-close) ReadNext: %v", err)
		}
		if f.IsTrailer {
			if st := f.Trailers.Get("Grpc-Status"); st != "" {
				if st != "0" {
					t.Fatalf("SendTaildropFiles grpc-status = %q, want 0", st)
				}
				break
			}
			continue
		}
		var sm daemon.TaildropSendServerMessage
		if err := proto.Unmarshal(f.Data, &sm); err != nil {
			t.Fatal(err)
		}
		if p := sm.GetProgress(); p != nil && p.GetFileCompleted() && p.GetSentBytes() == int64(len(payload)) {
			sawCompleted = true
		}
	}
	if !sawCompleted {
		t.Fatalf("did not receive FileCompleted=true progress before stream close")
	}
	wsNoHalfClose.Close()

	// SendTaildropFiles over WebSocket WITH explicit 0x01 half-close
	wsWithHalfClose := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/SendTaildropFiles", nil, false)
	_ = wsWithHalfClose.Send(&daemon.TaildropSendClientMessage{
		Message: &daemon.TaildropSendClientMessage_Start{Start: &daemon.TaildropSendStart{
			EndpointTag:  "ts-main",
			PeerStableID: "peer-macbook-pro",
			Files:        []*daemon.TaildropOutgoingFile{{Name: "small.txt", Size: 3}},
		}},
	})
	_ = wsWithHalfClose.Send(&daemon.TaildropSendClientMessage{
		Message: &daemon.TaildropSendClientMessage_Chunk{Chunk: &daemon.TaildropFileChunk{Data: []byte("abc")}},
	})
	_ = wsWithHalfClose.Send(&daemon.TaildropSendClientMessage{
		Message: &daemon.TaildropSendClientMessage_FileDone{FileDone: &daemon.TaildropFileDone{}},
	})
	_ = wsWithHalfClose.SendHalfClose()
	wsWithHalfClose.ExpectTrailerStatus(0)
	wsWithHalfClose.Close()

	_ = status.Code
	_ = codes.OK
}

func TestTailscaleReauthenticateFlowAndAuthKeyGuard(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true})
	ctx := env.ctxWithMeta("", "en")
	hc := env.httpClient()

	tsStream, err := env.client.SubscribeTailscaleStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeTailscaleStatus: %v", err)
	}
	notifStream, err := env.client.SubscribeNotifications(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeNotifications: %v", err)
	}
	u0, err := tsStream.Recv()
	if err != nil || len(u0.GetEndpoints()) < 1 {
		t.Fatalf("initial tailscale status = %v, %v", u0, err)
	}
	origGroups := len(u0.GetEndpoints()[0].GetUserGroups())

	// Unknown endpoint -> NotFound
	if _, err := env.client.TailscaleReauthenticate(ctx, &daemon.TailscaleReauthenticateRequest{EndpointTag: "missing-ts"}); status.Code(err) != codes.NotFound {
		t.Fatalf("TailscaleReauthenticate(missing) = %v, want NotFound", status.Code(err))
	}

	// Reauthenticate while Running -> sets fresh authURL WITHOUT clearing peers/network metadata, emits typeID 10
	if _, err := env.client.TailscaleReauthenticate(ctx, &daemon.TailscaleReauthenticateRequest{EndpointTag: "ts-main"}); err != nil {
		t.Fatalf("TailscaleReauthenticate: %v", err)
	}
	uReauth, err := tsStream.Recv()
	if err != nil {
		t.Fatalf("tsStream.Recv after reauth: %v", err)
	}
	epReauth := uReauth.GetEndpoints()[0]
	if !strings.HasPrefix(epReauth.GetAuthURL(), "https://") || len(epReauth.GetUserGroups()) != origGroups || epReauth.GetNetworkName() == "" {
		t.Fatalf("unexpected reauth state (must keep peers & set authURL): %+v", epReauth)
	}
	nev, err := notifStream.Recv()
	if err != nil || nev.GetSend().GetTypeID() != 10 || nev.GetSend().GetOpenURL() != epReauth.GetAuthURL() {
		t.Fatalf("expected typeID 10 auth notification, got %+v, %v", nev, err)
	}

	// Transition Running via control API clears authURL
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/tailscale/ts-main/state", map[string]any{"backendState": "Running"}, nil)
	if code != http.StatusOK {
		t.Fatalf("tailscale state Running = %d", code)
	}
	uDone, err := tsStream.Recv()
	if err != nil {
		t.Fatalf("tsStream.Recv after Running: %v", err)
	}
	if uDone.GetEndpoints()[0].GetBackendState() != "Running" || uDone.GetEndpoints()[0].GetAuthURL() != "" {
		t.Fatalf("expected Running with empty authURL after reauth completion, got %+v", uDone.GetEndpoints()[0])
	}

	// Endpoint with keyAuth: true -> FailedPrecondition
	keyEnv := startTestEnv(t, testEnvConfig{
		Scenario: "minimal",
		Static:   true,
		Fixture: &state.Fixture{
			Tailscale: []state.FixtureTailscaleEndpoint{
				{
					EndpointTag:  "ts-keyauth",
					BackendState: "Running",
					KeyAuth:      true,
				},
			},
		},
	})
	if _, err := keyEnv.client.TailscaleReauthenticate(ctx, &daemon.TailscaleReauthenticateRequest{EndpointTag: "ts-keyauth"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("TailscaleReauthenticate(keyAuth=true) = %v, want FailedPrecondition", status.Code(err))
	}
}
