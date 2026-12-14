package tests

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestCoreVersionStartedAtWarningsAndServiceStatus(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true})
	ctx := env.ctxWithMeta("", "en")

	ver, err := env.client.GetVersion(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("GetVersion: %v", err)
	}
	if ver.GetApiVersion() != 5 || ver.GetVersion() != "1.15.0-mock" {
		t.Fatalf("GetVersion = %+v", ver)
	}

	startedAt, err := env.client.GetStartedAt(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("GetStartedAt: %v", err)
	}
	// Unix milliseconds (> 1e12)
	if startedAt.GetStartedAt() < 1_000_000_000_000 {
		t.Fatalf("startedAt = %d, expected Unix milliseconds", startedAt.GetStartedAt())
	}

	// GetDeprecatedWarnings must be repeatable (non-destructive)
	w1, err := env.client.GetDeprecatedWarnings(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("GetDeprecatedWarnings #1: %v", err)
	}
	w2, err := env.client.GetDeprecatedWarnings(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("GetDeprecatedWarnings #2: %v", err)
	}
	if len(w1.GetWarnings()) < 2 || len(w1.GetWarnings()) != len(w2.GetWarnings()) {
		t.Fatalf("warnings not repeatable: %d vs %d", len(w1.GetWarnings()), len(w2.GetWarnings()))
	}
	var hasNormal, hasImpending, hasTunStack bool
	for _, w := range w1.GetWarnings() {
		if !strings.HasPrefix(w.GetMigrationLink(), "https://") {
			t.Fatalf("invalid migrationLink: %q", w.GetMigrationLink())
		}
		if strings.Contains(w.GetMessage(), "`stack` option in TUN") || strings.Contains(w.GetMigrationLink(), "migrate-tun-stack") {
			hasTunStack = true
		}
		if w.GetImpending() {
			hasImpending = true
		} else {
			hasNormal = true
		}
	}
	if !hasNormal || !hasImpending || !hasTunStack {
		t.Fatalf("expected normal, impending, and 1.15 tun.stack warnings: normal=%v impending=%v tunStack=%v", hasNormal, hasImpending, hasTunStack)
	}

	// SubscribeServiceStatus immediate STARTED + FATAL transition
	stStream, err := env.client.SubscribeServiceStatus(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeServiceStatus: %v", err)
	}
	s1, err := stStream.Recv()
	if err != nil || s1.GetStatus() != daemon.ServiceStatus_STARTED {
		t.Fatalf("initial service status = %v, %v", s1, err)
	}
	hc := env.httpClient()
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/service-status", map[string]any{
		"status":       "FATAL",
		"errorMessage": "tun interface creation failed",
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("POST /_mock/service-status = %d", code)
	}
	s2, err := stStream.Recv()
	if err != nil || s2.GetStatus() != daemon.ServiceStatus_FATAL || s2.GetErrorMessage() == "" {
		t.Fatalf("fatal service status = %v, %v", s2, err)
	}
}

func TestCoreStatusConnectionsCoherenceDeltaAndIdleZeroFlush(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, Seed: 7})
	ctx := env.ctxWithMeta("", "")
	hc := env.httpClient()

	statusStream, err := env.client.SubscribeStatus(ctx, &daemon.SubscribeStatusRequest{
		Interval: int64(60 * time.Millisecond),
	})
	if err != nil {
		t.Fatalf("SubscribeStatus: %v", err)
	}
	connStream, err := env.client.SubscribeConnections(ctx, &daemon.SubscribeConnectionsRequest{
		Interval: int64(60 * time.Millisecond),
	})
	if err != nil {
		t.Fatalf("SubscribeConnections: %v", err)
	}

	st0, err := statusStream.Recv()
	if err != nil {
		t.Fatalf("statusStream.Recv: %v", err)
	}
	ce0, err := connStream.Recv()
	if err != nil {
		t.Fatalf("connStream.Recv: %v", err)
	}
	if !ce0.GetReset_() {
		t.Fatalf("expected initial ConnectionEvents reset=true")
	}

	var activeCount int32
	var sumUp, sumDown int64
	var firstActiveID string
	var sawLeafFirst bool
	for _, ev := range ce0.GetEvents() {
		if ev.GetType() != daemon.ConnectionEventType_CONNECTION_EVENT_NEW || ev.GetConnection() == nil {
			t.Fatalf("unexpected initial event: %+v", ev)
		}
		c := ev.GetConnection()
		if c.GetCreatedAt() < 1_000_000_000_000 {
			t.Fatalf("connection createdAt = %d, expected Unix ms", c.GetCreatedAt())
		}
		if c.GetInboundType() != strings.ToLower(c.GetInboundType()) || c.GetOutboundType() != strings.ToLower(c.GetOutboundType()) {
			t.Fatalf("connection wire types must be lowercase: %q / %q", c.GetInboundType(), c.GetOutboundType())
		}
		sumUp += c.GetUplinkTotal()
		sumDown += c.GetDownlinkTotal()
		if c.GetClosedAt() == 0 {
			activeCount++
			if firstActiveID == "" {
				firstActiveID = c.GetId()
			}
			if len(c.GetChainList()) == 3 && c.GetChainList()[0] == c.GetOutbound() && c.GetChainList()[2] == "proxy" {
				sawLeafFirst = true
			}
		} else if c.GetClosedAt() < 1_000_000_000_000 {
			t.Fatalf("closed connection closedAt = %d, expected Unix ms", c.GetClosedAt())
		}
	}
	if !sawLeafFirst {
		t.Fatalf("expected leaf-first chainList like [jp-01, auto, proxy]")
	}
	if st0.GetConnectionsIn() != activeCount || st0.GetConnectionsOut() != activeCount {
		t.Fatalf("Status counts (%d, %d) != active connections (%d)", st0.GetConnectionsIn(), st0.GetConnectionsOut(), activeCount)
	}
	if st0.GetUplinkTotal() != sumUp || st0.GetDownlinkTotal() != sumDown {
		t.Fatalf("Status totals (%d, %d) != connection sum (%d, %d)", st0.GetUplinkTotal(), st0.GetDownlinkTotal(), sumUp, sumDown)
	}

	// Advance 1 tick -> must emit delta-only UPDATE (Connection == nil), followed by an idle zero-delta flush
	code, _ := doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/simulation", map[string]any{"action": "step", "ticks": 1}, nil)
	if code != http.StatusOK {
		t.Fatalf("step simulation = %d", code)
	}

	var sawUpdate, sawZeroFlush bool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && (!sawUpdate || !sawZeroFlush) {
		batch, err := connStream.Recv()
		if err != nil {
			t.Fatalf("connStream.Recv during delta/flush: %v", err)
		}
		for _, ev := range batch.GetEvents() {
			if ev.GetType() == daemon.ConnectionEventType_CONNECTION_EVENT_UPDATE {
				if ev.GetConnection() != nil {
					t.Fatalf("CONNECTION_EVENT_UPDATE must be delta-only without connection payload")
				}
				if ev.GetUplinkDelta() > 0 || ev.GetDownlinkDelta() > 0 {
					sawUpdate = true
				} else if ev.GetUplinkDelta() == 0 && ev.GetDownlinkDelta() == 0 && sawUpdate {
					sawZeroFlush = true
				}
			}
		}
	}
	if !sawUpdate || !sawZeroFlush {
		t.Fatalf("missing delta update (%v) or idle zero-delta flush (%v)", sawUpdate, sawZeroFlush)
	}

	// Close unknown connection -> NOT_FOUND
	if _, err := env.client.CloseConnection(ctx, &daemon.CloseConnectionRequest{Id: "non-existent"}); status.Code(err) != codes.NotFound {
		t.Fatalf("CloseConnection(unknown) = %v, want NotFound", status.Code(err))
	}

	// Close single active connection -> emits CLOSED with Unix ms closedAt and updates Status
	if _, err := env.client.CloseConnection(ctx, &daemon.CloseConnectionRequest{Id: firstActiveID}); err != nil {
		t.Fatalf("CloseConnection: %v", err)
	}
	var closedEvent *daemon.ConnectionEvent
	for closedEvent == nil {
		batch, err := connStream.Recv()
		if err != nil {
			t.Fatalf("connStream.Recv close: %v", err)
		}
		for _, ev := range batch.GetEvents() {
			if ev.GetType() == daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED && ev.GetId() == firstActiveID {
				closedEvent = ev
				break
			}
		}
	}
	if closedEvent.GetClosedAt() < 1_000_000_000_000 {
		t.Fatalf("closedAt = %d, expected Unix ms", closedEvent.GetClosedAt())
	}

	// CloseAllConnections -> zeroes active connection count
	if _, err := env.client.CloseAllConnections(ctx, &emptypb.Empty{}); err != nil {
		t.Fatalf("CloseAllConnections: %v", err)
	}
	for {
		st, err := statusStream.Recv()
		if err != nil {
			t.Fatalf("statusStream.Recv after CloseAll: %v", err)
		}
		if st.GetConnectionsIn() == 0 && st.GetConnectionsOut() == 0 {
			break
		}
	}

	// Toggle trafficAvailable=false -> zeroes totals/rates
	f := false
	doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/config", map[string]any{"trafficAvailable": f}, nil)
	for {
		st, err := statusStream.Recv()
		if err != nil {
			t.Fatalf("statusStream.Recv trafficAvailable=false: %v", err)
		}
		if !st.GetTrafficAvailable() {
			if st.GetUplinkTotal() != 0 || st.GetDownlinkTotal() != 0 || st.GetUplink() != 0 || st.GetDownlink() != 0 {
				t.Fatalf("expected 0 traffic when trafficAvailable=false: %+v", st)
			}
			break
		}
	}

	// Toggle connectionTrackingAvailable=false -> UNIMPLEMENTED on SubscribeConnections
	doControlJSON(t, hc, http.MethodPost, env.base+"/_mock/config", map[string]any{"connectionTrackingAvailable": false}, nil)
	unimplStream, err := env.client.SubscribeConnections(ctx, &daemon.SubscribeConnectionsRequest{})
	if err == nil {
		_, err = unimplStream.Recv()
	}
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("SubscribeConnections when disabled = %v, want Unimplemented", status.Code(err))
	}
}

func TestCoreGroupsOutboundsURLTestClashModeAndLogs(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true, Seed: 42})
	ctx := env.ctxWithMeta("", "")

	groupsStream, err := env.client.SubscribeGroups(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeGroups: %v", err)
	}
	obStream, err := env.client.SubscribeOutbounds(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeOutbounds: %v", err)
	}

	g0, err := groupsStream.Recv()
	if err != nil {
		t.Fatalf("groupsStream.Recv: %v", err)
	}
	ob0, err := obStream.Recv()
	if err != nil {
		t.Fatalf("obStream.Recv: %v", err)
	}

	// Check lowercase wire types and endpoints in SubscribeOutbounds
	obMap := map[string]*daemon.GroupItem{}
	for _, item := range ob0.GetOutbounds() {
		if item.GetType() != strings.ToLower(item.GetType()) {
			t.Fatalf("outbound type not lowercase: %q", item.GetType())
		}
		obMap[item.GetTag()] = item
	}
	for _, tag := range []string{"proxy", "auto", "jp-01", "masque-01", "tailcat-01", "ts-main", "oc-corp", "ovpn-corp", "ikev2-corp"} {
		if _, ok := obMap[tag]; !ok {
			t.Fatalf("SubscribeOutbounds missing %q", tag)
		}
	}
	if obMap["masque-01"].GetType() != "masque-client" || obMap["tailcat-01"].GetType() != "tailcat" || obMap["ikev2-corp"].GetType() != "ikev2-client" {
		t.Fatalf("unexpected 1.15 outbound wire types: masque=%q tailcat=%q ikev2=%q", obMap["masque-01"].GetType(), obMap["tailcat-01"].GetType(), obMap["ikev2-corp"].GetType())
	}

	// SelectOutbound invalid cases
	if _, err := env.client.SelectOutbound(ctx, &daemon.SelectOutboundRequest{GroupTag: "auto", OutboundTag: "jp-01"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SelectOutbound on urltest = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := env.client.SelectOutbound(ctx, &daemon.SelectOutboundRequest{GroupTag: "proxy", OutboundTag: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("SelectOutbound unknown outbound = %v, want NotFound", status.Code(err))
	}

	// SelectOutbound valid broadcasts immediately
	if _, err := env.client.SelectOutbound(ctx, &daemon.SelectOutboundRequest{GroupTag: "proxy", OutboundTag: "us-01"}); err != nil {
		t.Fatalf("SelectOutbound: %v", err)
	}
	g1, err := groupsStream.Recv()
	if err != nil {
		t.Fatalf("groupsStream.Recv after SelectOutbound: %v", err)
	}
	if g1.GetGroup()[0].GetSelected() != "us-01" {
		t.Fatalf("proxy selected = %q, want us-01", g1.GetGroup()[0].GetSelected())
	}

	// SetGroupExpand broadcasts immediately
	if _, err := env.client.SetGroupExpand(ctx, &daemon.SetGroupExpandRequest{GroupTag: "streaming", IsExpand: true}); err != nil {
		t.Fatalf("SetGroupExpand: %v", err)
	}
	g2, err := groupsStream.Recv()
	if err != nil {
		t.Fatalf("groupsStream.Recv after SetGroupExpand: %v", err)
	}
	if !g2.GetGroup()[2].GetIsExpand() {
		t.Fatalf("expected streaming isExpand=true")
	}

	// URLTest syncs urlTestTime (Unix seconds) & urlTestDelay across both SubscribeGroups and SubscribeOutbounds
	if _, err := env.client.URLTest(ctx, &daemon.URLTestRequest{OutboundTag: "unknown"}); status.Code(err) != codes.NotFound {
		t.Fatalf("URLTest(unknown) = %v, want NotFound", status.Code(err))
	}
	if _, err := env.client.URLTest(ctx, &daemon.URLTestRequest{OutboundTag: "auto"}); err != nil {
		t.Fatalf("URLTest(auto): %v", err)
	}
	g3, err := groupsStream.Recv()
	if err != nil {
		t.Fatalf("groupsStream.Recv after URLTest: %v", err)
	}
	var gJP *daemon.GroupItem
	for _, it := range g3.GetGroup()[1].GetItems() {
		if it.GetTag() == "jp-01" {
			gJP = it
			break
		}
	}
	var ob3 *daemon.OutboundList
	var oJP *daemon.GroupItem
	for {
		ob3, err = obStream.Recv()
		if err != nil {
			t.Fatalf("obStream.Recv after URLTest: %v", err)
		}
		for _, it := range ob3.GetOutbounds() {
			if it.GetTag() == "jp-01" && it.GetUrlTestTime() == gJP.GetUrlTestTime() && it.GetUrlTestDelay() == gJP.GetUrlTestDelay() {
				oJP = it
				break
			}
		}
		if oJP != nil {
			break
		}
	}
	if gJP == nil || oJP == nil || gJP.GetUrlTestTime() != oJP.GetUrlTestTime() || gJP.GetUrlTestDelay() != oJP.GetUrlTestDelay() {
		t.Fatalf("URLTest mismatch between Groups (%+v) and Outbounds (%+v)", gJP, oJP)
	}
	if gJP.GetUrlTestTime() > 10_000_000_000 {
		t.Fatalf("urlTestTime = %d, expected Unix seconds", gJP.GetUrlTestTime())
	}

	// Clash Mode
	cmStatus, err := env.client.GetClashModeStatus(ctx, &emptypb.Empty{})
	if err != nil || len(cmStatus.GetModeList()) != 3 || cmStatus.GetCurrentMode() != "Rule" {
		t.Fatalf("GetClashModeStatus = %+v, %v", cmStatus, err)
	}
	cmStream, err := env.client.SubscribeClashMode(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeClashMode: %v", err)
	}
	cm0, err := cmStream.Recv()
	if err != nil || cm0.GetMode() != "Rule" {
		t.Fatalf("initial clash mode = %v, %v", cm0, err)
	}
	if _, err := env.client.SetClashMode(ctx, &daemon.ClashMode{Mode: "invalid"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("SetClashMode(invalid) = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := env.client.SetClashMode(ctx, &daemon.ClashMode{Mode: "global"}); err != nil {
		t.Fatalf("SetClashMode(global): %v", err)
	}
	cm1, err := cmStream.Recv()
	if err != nil || cm1.GetMode() != "Global" {
		t.Fatalf("streamed clash mode = %v, %v", cm1, err)
	}

	// Logs: ANSI lines + ClearLogs reset:true
	defLvl, err := env.client.GetDefaultLogLevel(ctx, &emptypb.Empty{})
	if err != nil || defLvl.GetLevel() != daemon.LogLevel_INFO {
		t.Fatalf("GetDefaultLogLevel = %+v, %v", defLvl, err)
	}
	logStream, err := env.client.SubscribeLog(ctx, &emptypb.Empty{})
	if err != nil {
		t.Fatalf("SubscribeLog: %v", err)
	}
	l0, err := logStream.Recv()
	if err != nil || !l0.GetReset_() || len(l0.GetMessages()) == 0 {
		t.Fatalf("initial SubscribeLog = %+v, %v", l0, err)
	}
	hasANSI := false
	for _, m := range l0.GetMessages() {
		if strings.Contains(m.GetMessage(), "\x1b[") {
			hasANSI = true
			break
		}
	}
	if !hasANSI {
		t.Fatalf("expected seeded ANSI colored log entries")
	}
	if _, err := env.client.ClearLogs(ctx, &emptypb.Empty{}); err != nil {
		t.Fatalf("ClearLogs: %v", err)
	}
	for {
		lx, err := logStream.Recv()
		if err != nil {
			t.Fatalf("logStream.Recv after ClearLogs: %v", err)
		}
		if lx.GetReset_() && len(lx.GetMessages()) == 0 {
			break
		}
	}
	_ = context.Background()
	_ = g0
}
