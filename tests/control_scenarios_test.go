package tests

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/control"
	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestAllBuiltInScenariosAndStaticDeterminism(t *testing.T) {
	// Verify all 5 scenarios start cleanly
	for _, scenario := range state.ScenarioNames {
		t.Run("scenario_"+scenario, func(t *testing.T) {
			env := startTestEnv(t, testEnvConfig{
				Scenario: scenario,
				Static:   true,
				Seed:     42,
			})
			ctx := env.ctxWithMeta("", "")

			ver, err := env.client.GetVersion(ctx, &emptypb.Empty{})
			if err != nil || ver.GetApiVersion() != 5 {
				t.Fatalf("GetVersion = %+v, %v", ver, err)
			}
			gStream, _ := env.client.SubscribeGroups(ctx, &emptypb.Empty{})
			g, err := gStream.Recv()
			if err != nil {
				t.Fatalf("SubscribeGroups: %v", err)
			}
			tsStream, _ := env.client.SubscribeTailscaleStatus(ctx, &emptypb.Empty{})
			ts, err := tsStream.Recv()
			if err != nil {
				t.Fatalf("SubscribeTailscaleStatus: %v", err)
			}

			switch scenario {
			case "empty":
				if len(g.GetGroup()) != 0 || len(ts.GetEndpoints()) != 0 {
					t.Fatalf("empty scenario not empty: groups=%d ts=%d", len(g.GetGroup()), len(ts.GetEndpoints()))
				}
			case "minimal":
				if len(g.GetGroup()) == 0 || len(ts.GetEndpoints()) != 0 {
					t.Fatalf("minimal scenario mismatch: groups=%d ts=%d", len(g.GetGroup()), len(ts.GetEndpoints()))
				}
			case "auth-challenges":
				if len(ts.GetEndpoints()) != 3 {
					t.Fatalf("auth-challenges tailscale count = %d, want 3", len(ts.GetEndpoints()))
				}
				var foundReauth bool
				for _, ep := range ts.GetEndpoints() {
					if ep.GetEndpointTag() == "ts-reauth" && ep.GetBackendState() == "NeedsLogin" && ep.GetAuthURL() == "" && !ep.GetKeyAuth() {
						foundReauth = true
					}
				}
				if !foundReauth {
					t.Fatalf("auth-challenges missing ts-reauth (NeedsLogin, empty authURL, keyAuth=false): %+v", ts.GetEndpoints())
				}
			case "degraded":
				warns, _ := env.client.GetDeprecatedWarnings(ctx, &emptypb.Empty{})
				if len(warns.GetWarnings()) == 0 || !warns.GetWarnings()[0].GetImpending() {
					t.Fatalf("degraded scenario expected impending warnings: %+v", warns)
				}
				ikeStream, err := env.client.SubscribeIKEv2Status(ctx, &emptypb.Empty{})
				if err != nil {
					t.Fatalf("SubscribeIKEv2Status(degraded): %v", err)
				}
				ikeUpd, err := ikeStream.Recv()
				if err != nil || len(ikeUpd.GetEndpoints()) == 0 || ikeUpd.GetEndpoints()[0].GetState() != "error" || ikeUpd.GetEndpoints()[0].GetLastError() == "" {
					t.Fatalf("degraded scenario expected IKEv2 error with lastError: %+v, %v", ikeUpd, err)
				}
			}
		})
	}

	// Determinism: two consecutive --static --seed 42 runs produce identical initial snapshots with zero background drift
	envA := startTestEnv(t, testEnvConfig{Scenario: "full", Static: true, Seed: 42})
	envB := startTestEnv(t, testEnvConfig{Scenario: "full", Static: true, Seed: 42})
	ctx := context.Background()

	snap := func(c daemon.StartedServiceClient) ([]byte, []byte, []byte, []byte) {
		gs, _ := c.SubscribeGroups(ctx, &emptypb.Empty{})
		g, _ := gs.Recv()
		cs, _ := c.SubscribeConnections(ctx, &daemon.SubscribeConnectionsRequest{})
		ce, _ := cs.Recv()
		ts, _ := c.SubscribeTailscaleStatus(ctx, &emptypb.Empty{})
		tu, _ := ts.Recv()
		ls, _ := c.SubscribeLog(ctx, &emptypb.Empty{})
		l, _ := ls.Recv()
		gb, _ := proto.Marshal(g)
		ceb, _ := proto.Marshal(ce)
		tub, _ := proto.Marshal(tu)
		lb, _ := proto.Marshal(l)
		return gb, ceb, tub, lb
	}

	gA, cA, tA, lA := snap(envA.client)
	gB, cB, tB, lB := snap(envB.client)
	if string(gA) != string(gB) || string(cA) != string(cB) || string(tA) != string(tB) || string(lA) != string(lB) {
		t.Fatalf("two --static --seed 42 runs produced different snapshots")
	}

	// Verify zero background drift after 150ms
	time.Sleep(150 * time.Millisecond)
	gA2, cA2, tA2, lA2 := snap(envA.client)
	if string(gA) != string(gA2) || string(cA) != string(cA2) || string(tA) != string(tA2) || string(lA) != string(lA2) {
		t.Fatalf("static mode experienced background drift")
	}
}

func TestControlLoopbackGuardrailMockSecretResetAndFaults(t *testing.T) {
	// 1. Loopback guardrail checks
	if control.IsLoopbackListenAddr("0.0.0.0:9091") {
		t.Fatalf("0.0.0.0:9091 must NOT be treated as loopback")
	}
	if control.IsLoopbackListenAddr(":9091") {
		t.Fatalf(":9091 must NOT be treated as loopback")
	}
	if !control.IsLoopbackListenAddr("127.0.0.1:9091") || !control.IsLoopbackListenAddr("[::1]:9091") || !control.IsLoopbackListenAddr("localhost:9091") {
		t.Fatalf("loopback addresses not recognized")
	}

	// Disabled /_mock/* returns 404
	disEnv := startTestEnv(t, testEnvConfig{Static: true, DisableMock: true})
	code, _ := doControlJSON(t, disEnv.httpClient(), http.MethodGet, disEnv.base+"/_mock/state", nil, nil)
	if code != http.StatusNotFound {
		t.Fatalf("disabled /_mock/state = %d, want 404", code)
	}

	// 2. --mock-secret enforcement + live /_mock/reset + fault injection across all 3 transports
	env := startTestEnv(t, testEnvConfig{
		Static:     true,
		Seed:       42,
		MockSecret: "ctrl-secret",
	})
	hc := env.httpClient()
	mockHdr := map[string]string{"Authorization": "Bearer ctrl-secret"}

	// Unauthenticated /_mock/state -> 401
	unauthCode, _ := doControlJSON(t, hc, http.MethodGet, env.base+"/_mock/state", nil, nil)
	if unauthCode != http.StatusUnauthorized {
		t.Fatalf("unauth /_mock/state = %d, want 401", unauthCode)
	}

	// HTML control panel works with mock-secret
	panelReq, _ := http.NewRequest(http.MethodGet, env.base+"/_mock/", nil)
	panelReq.Header.Set("Authorization", "Bearer ctrl-secret")
	panelResp, err := hc.Do(panelReq)
	if err != nil {
		t.Fatal(err)
	}
	panelResp.Body.Close()
	if panelResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /_mock/ = %d, want 200", panelResp.StatusCode)
	}

	// Invalid JSON fixture on reset -> 400 Bad Request
	badCode, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/reset", map[string]any{
		"scenario": "unknown-scenario",
	}, mockHdr)
	if badCode != http.StatusBadRequest {
		t.Fatalf("invalid scenario reset = %d, want 400", badCode)
	}

	// Open live streams before reset, then reset to "minimal" and verify streams update in-place without disconnecting
	ctx := env.ctxWithMeta("", "")
	grpStream, err := env.client.SubscribeGroups(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	connStream, err := env.client.SubscribeConnections(ctx, &daemon.SubscribeConnectionsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	gInit, _ := grpStream.Recv()
	_, _ = connStream.Recv()
	if len(gInit.GetGroup()) != 3 {
		t.Fatalf("expected 3 initial groups, got %d", len(gInit.GetGroup()))
	}

	resetCode, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/reset", map[string]any{
		"scenario": "minimal",
		"seed":     99,
		"static":   true,
	}, mockHdr)
	if resetCode != http.StatusOK {
		t.Fatalf("reset to minimal = %d, want 200", resetCode)
	}
	gReset, err := grpStream.Recv()
	if err != nil || len(gReset.GetGroup()) != 2 {
		t.Fatalf("expected live SubscribeGroups reset to 2 groups without drop, got %v, %v", len(gReset.GetGroup()), err)
	}
	cReset, err := connStream.Recv()
	if err != nil || !cReset.GetReset_() {
		t.Fatalf("expected live SubscribeConnections reset=true frame, got %+v, %v", cReset, err)
	}

	// Reset back to full with custom fixture
	fixCode, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/reset", map[string]any{
		"scenario": "full",
		"fixture": map[string]any{
			"currentMode": "Direct",
		},
	}, mockHdr)
	if fixCode != http.StatusOK {
		t.Fatalf("fixture reset = %d, want 200", fixCode)
	}
	cm, _ := env.client.GetClashModeStatus(ctx, &emptypb.Empty{})
	if cm.GetCurrentMode() != "Direct" {
		t.Fatalf("fixture currentMode = %q, want Direct", cm.GetCurrentMode())
	}

	// Fault injection across native gRPC, gRPC-Web, and WebSocket with count=3 auto-expiry + delayMs
	fCode, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/faults", map[string]any{
		"method":  "*",
		"code":    "UNAVAILABLE",
		"message": "simulated outage",
		"delayMs": 20,
		"count":   3,
	}, mockHdr)
	if fCode != http.StatusOK {
		t.Fatalf("POST /_mock/faults = %d", fCode)
	}

	// Hit 1: native gRPC
	tStart := time.Now()
	if _, err := env.client.GetVersion(ctx, &emptypb.Empty{}); status.Code(err) != codes.Unavailable || time.Since(tStart) < 15*time.Millisecond {
		t.Fatalf("hit 1 native gRPC err=%v elapsed=%v", err, time.Since(tStart))
	}
	// Hit 2: gRPC-Web
	_, hdr2, frames2 := callGRPCWeb(t, env.base, hc, "application/grpc-web+proto", "/daemon.StartedService/GetVersion", &emptypb.Empty{}, nil)
	if hdr2.Get("Grpc-Status") != "14" || frames2[len(frames2)-1].Trailers.Get("Grpc-Status") != "14" {
		t.Fatalf("hit 2 gRPC-Web expected 14 UNAVAILABLE, got hdr=%v frames=%+v", hdr2, frames2)
	}
	// Hit 3: WebSocket
	wsFault := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/StartTailscaleSSHSession", nil, false)
	wsFault.ExpectTrailerStatus(int(codes.Unavailable))
	wsFault.Close()

	// Hit 4: count=3 has expired -> succeeds normally!
	if ver, err := env.client.GetVersion(ctx, &emptypb.Empty{}); err != nil || ver.GetApiVersion() != 5 {
		t.Fatalf("hit 4 after expiry failed: %v, %v", ver, err)
	}

	// Set persistent fault then DELETE /_mock/faults?method=GetVersion
	doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/faults", map[string]any{
		"method": "GetVersion",
		"code":   "PERMISSION_DENIED",
		"count":  0,
	}, mockHdr)
	if _, err := env.client.GetVersion(ctx, &emptypb.Empty{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied, got %v", status.Code(err))
	}
	delCode, _ := doControlJSON(t, hc, http.MethodDelete, env.base+"/_mock/faults?method=GetVersion", nil, mockHdr)
	if delCode != http.StatusOK {
		t.Fatalf("DELETE /_mock/faults = %d", delCode)
	}
	if _, err := env.client.GetVersion(ctx, &emptypb.Empty{}); err != nil {
		t.Fatalf("expected GetVersion OK after delete, got %v", err)
	}
}

func TestResourceSafetySlowReadersAndAbruptCancellations(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: false, FastTests: true})
	hc := env.httpClient()

	// Open 12 slow/unread streams and leave them unread while mutating state rapidly
	var cancels []context.CancelFunc
	for i := 0; i < 6; i++ {
		c1, cancel1 := context.WithCancel(context.Background())
		cancels = append(cancels, cancel1)
		s1, err := env.client.SubscribeGroups(c1, &emptypb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = s1.Recv() // read initial, then stall!

		c2, cancel2 := context.WithCancel(context.Background())
		cancels = append(cancels, cancel2)
		s2, err := env.client.SubscribeLog(c2, &emptypb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = s2.Recv() // read initial, then stall!
	}

	// Mutate state 40 times concurrently; slow readers must never deadlock mutations or active reader
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			target := "jp-01"
			if i%2 == 1 {
				target = "us-01"
			}
			_, _ = env.client.SelectOutbound(context.Background(), &daemon.SelectOutboundRequest{
				GroupTag:    "proxy",
				OutboundTag: target,
			})
			_, _ = doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/events/log", map[string]any{
				"level":   "INFO",
				"message": "stress log line",
			}, nil)
		}
	}()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("mutations deadlocked due to slow stream readers")
	}

	for _, c := range cancels {
		c()
	}
}
