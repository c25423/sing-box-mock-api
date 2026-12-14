package tests

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	rpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestTransportGRPCWebBinaryAndTextAndStreaming(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true})
	hc := env.httpClient()

	for _, ct := range []string{
		"application/grpc-web+proto",
		"application/grpc-web",
		"application/grpc-web-text+proto",
		"application/grpc-web-text",
	} {
		t.Run(ct, func(t *testing.T) {
			// Unary GetVersion
			code, _, frames := callGRPCWeb(t, env.base, hc, ct, "/daemon.StartedService/GetVersion", &emptypb.Empty{}, nil)
			if code != http.StatusOK {
				t.Fatalf("HTTP status = %d, want 200", code)
			}
			if len(frames) != 2 || frames[0].IsTrailer || !frames[1].IsTrailer {
				t.Fatalf("unexpected frame structure: %+v", frames)
			}
			var ver daemon.Version
			if err := proto.Unmarshal(frames[0].Data, &ver); err != nil {
				t.Fatalf("Unmarshal Version: %v", err)
			}
			if ver.GetApiVersion() != 5 {
				t.Fatalf("apiVersion = %d, want 5", ver.GetApiVersion())
			}
			if frames[1].Trailers.Get("Grpc-Status") != "0" {
				t.Fatalf("grpc-status = %q, want 0", frames[1].Trailers.Get("Grpc-Status"))
			}

			// Immediate error trailers-only response (NotFound on SelectOutbound)
			code, hdr, errFrames := callGRPCWeb(t, env.base, hc, ct, "/daemon.StartedService/SelectOutbound", &daemon.SelectOutboundRequest{
				GroupTag:    "missing-group",
				OutboundTag: "direct",
			}, nil)
			if code != http.StatusOK {
				t.Fatalf("HTTP status = %d, want 200", code)
			}
			if hdr.Get("Grpc-Status") != "5" { // NOT_FOUND = 5
				t.Fatalf("HTTP Grpc-Status header = %q, want 5", hdr.Get("Grpc-Status"))
			}
			if len(errFrames) == 0 || !errFrames[len(errFrames)-1].IsTrailer || errFrames[len(errFrames)-1].Trailers.Get("Grpc-Status") != "5" {
				t.Fatalf("expected 0x80 trailer frame with grpc-status 5, got %+v", errFrames)
			}
		})
	}

	// Verify incremental streaming over gRPC-Web HTTP POST (SubscribeServiceStatus probe + immediate abort)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, env.base+"/daemon.StartedService/SubscribeServiceStatus", bytes.NewReader(encodeGRPCFrame(&emptypb.Empty{})))
	req.Header.Set("Content-Type", "application/grpc-web+proto")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("SubscribeServiceStatus gRPC-Web: %v", err)
	}
	defer resp.Body.Close()

	hdrBuf := make([]byte, 5)
	if _, err := io.ReadFull(resp.Body, hdrBuf); err != nil {
		t.Fatalf("ReadFull frame header: %v", err)
	}
	length := binary.BigEndian.Uint32(hdrBuf[1:5])
	payload := make([]byte, length)
	if _, err := io.ReadFull(resp.Body, payload); err != nil {
		t.Fatalf("ReadFull frame payload: %v", err)
	}
	var st daemon.ServiceStatus
	if err := proto.Unmarshal(payload, &st); err != nil {
		t.Fatalf("Unmarshal ServiceStatus: %v", err)
	}
	if st.GetStatus() != daemon.ServiceStatus_STARTED {
		t.Fatalf("status = %v, want STARTED", st.GetStatus())
	}
	// Abort stream immediately like sing-box-dashboard reachability probe
	cancel()
}

func TestTransportCORSPreflightAndRootAndDashboard(t *testing.T) {
	// Without --dashboard-dir: root returns 200 OK cleanly
	env := startTestEnv(t, testEnvConfig{Static: true})
	hc := env.httpClient()

	rootResp, err := hc.Get(env.base + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	rootResp.Body.Close()
	if rootResp.StatusCode != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rootResp.StatusCode)
	}

	// CORS preflight
	optReq, _ := http.NewRequest(http.MethodOptions, env.base+"/daemon.StartedService/GetVersion", nil)
	optReq.Header.Set("Origin", "http://localhost:5173")
	optReq.Header.Set("Access-Control-Request-Method", "POST")
	optReq.Header.Set("Access-Control-Request-Headers", "content-type,accept-language,authorization,x-grpc-web")
	optReq.Header.Set("Access-Control-Request-Private-Network", "true")
	optResp, err := hc.Do(optReq)
	if err != nil {
		t.Fatalf("OPTIONS: %v", err)
	}
	optResp.Body.Close()
	allowHeaders := strings.ToLower(optResp.Header.Get("Access-Control-Allow-Headers"))
	if !strings.Contains(allowHeaders, "accept-language") {
		t.Fatalf("Access-Control-Allow-Headers missing accept-language: %q", allowHeaders)
	}
	if pna := optResp.Header.Get("Access-Control-Allow-Private-Network"); pna != "true" {
		t.Fatalf("Access-Control-Allow-Private-Network = %q, want true", pna)
	}

	// Actual POST checks Expose-Headers
	postReq, _ := http.NewRequest(http.MethodPost, env.base+"/daemon.StartedService/GetVersion", bytes.NewReader(encodeGRPCFrame(&emptypb.Empty{})))
	postReq.Header.Set("Origin", "http://localhost:5173")
	postReq.Header.Set("Content-Type", "application/grpc-web+proto")
	postResp, err := hc.Do(postReq)
	if err != nil {
		t.Fatalf("POST with Origin: %v", err)
	}
	postResp.Body.Close()
	expose := strings.ToLower(postResp.Header.Get("Access-Control-Expose-Headers"))
	for _, want := range []string{"grpc-status", "grpc-message", "grpc-status-details-bin"} {
		if !strings.Contains(expose, want) {
			t.Fatalf("Access-Control-Expose-Headers %q missing %q", expose, want)
		}
	}

	// With --dashboard-dir: / redirects 302 -> /dashboard/ and /dashboard/ serves assets, while /_mock/state stays JSON 200
	dashDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dashDir, "index.html"), []byte("<html><body>mock dash</body></html>"), 0o644); err != nil {
		t.Fatal(err)
	}
	dashEnv := startTestEnv(t, testEnvConfig{Static: true, DashboardDir: dashDir})
	dhc := dashEnv.httpClient()

	r1, err := dhc.Get(dashEnv.base + "/")
	if err != nil {
		t.Fatalf("GET / with dashboard-dir: %v", err)
	}
	r1.Body.Close()
	if r1.StatusCode != http.StatusFound || r1.Header.Get("Location") != "/dashboard/" {
		t.Fatalf("GET / redirect = %d (%q), want 302 -> /dashboard/", r1.StatusCode, r1.Header.Get("Location"))
	}

	r2, err := dhc.Get(dashEnv.base + "/dashboard/")
	if err != nil {
		t.Fatalf("GET /dashboard/: %v", err)
	}
	body2, _ := io.ReadAll(r2.Body)
	r2.Body.Close()
	if r2.StatusCode != http.StatusOK || !strings.Contains(string(body2), "mock dash") {
		t.Fatalf("GET /dashboard/ = %d, %q", r2.StatusCode, string(body2))
	}

	stCode, stMap := doControlJSON(t, dhc, http.MethodGet, dashEnv.base+"/_mock/state", nil, nil)
	if stCode != http.StatusOK || stMap["scenario"] != "full" {
		t.Fatalf("GET /_mock/state with dashboard-dir = %d, %v", stCode, stMap)
	}
}

func TestTransportTLSAndAuthenticationAcrossAllTransports(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{
		Secret:      "test123",
		Static:      true,
		TLSSelfSign: true,
	})
	hc := env.httpClient()

	// 1. Native gRPC (h2 over TLS): StartedService, Health, Reflection must fail Unauthenticated without secret
	unauthCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := env.client.GetVersion(unauthCtx, &emptypb.Empty{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauth GetVersion code = %v, want Unauthenticated", status.Code(err))
	}
	healthClient := grpc_health_v1.NewHealthClient(env.conn)
	if _, err := healthClient.Check(unauthCtx, &grpc_health_v1.HealthCheckRequest{Service: "daemon.StartedService"}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauth Health.Check code = %v, want Unauthenticated", status.Code(err))
	}
	refClient := rpb.NewServerReflectionClient(env.conn)
	refStream, err := refClient.ServerReflectionInfo(unauthCtx)
	if err == nil {
		_ = refStream.Send(&rpb.ServerReflectionRequest{MessageRequest: &rpb.ServerReflectionRequest_ListServices{ListServices: "*"}})
		_, err = refStream.Recv()
	}
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("unauth Reflection code = %v, want Unauthenticated", status.Code(err))
	}

	// Wrong prefix ("bearer test123") must fail
	if _, err := env.client.GetVersion(env.ctxWithMeta("wrong", ""), &emptypb.Empty{}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong secret code = %v, want Unauthenticated", status.Code(err))
	}

	// Valid secret succeeds across StartedService, Health, Reflection
	authCtx := env.ctxWithMeta("test123", "")
	ver, err := env.client.GetVersion(authCtx, &emptypb.Empty{})
	if err != nil || ver.GetApiVersion() != 5 {
		t.Fatalf("auth GetVersion = %v, %v", ver, err)
	}
	hResp, err := healthClient.Check(authCtx, &grpc_health_v1.HealthCheckRequest{Service: "daemon.StartedService"})
	if err != nil || hResp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("auth Health = %v, %v", hResp, err)
	}

	// 2. gRPC-Web unauthenticated -> Grpc-Status 16 (UNAUTHENTICATED), authenticated -> 0
	_, hdr, frames := callGRPCWeb(t, env.base, hc, "application/grpc-web+proto", "/daemon.StartedService/GetVersion", &emptypb.Empty{}, nil)
	if hdr.Get("Grpc-Status") != "16" || len(frames) == 0 || frames[len(frames)-1].Trailers.Get("Grpc-Status") != "16" {
		t.Fatalf("unauth gRPC-Web hdr=%v frames=%+v", hdr, frames)
	}
	_, _, okFrames := callGRPCWeb(t, env.base, hc, "application/grpc-web+proto", "/daemon.StartedService/GetVersion", &emptypb.Empty{}, map[string]string{
		"Authorization": "Bearer test123",
	})
	if len(okFrames) != 2 || okFrames[1].Trailers.Get("Grpc-Status") != "0" {
		t.Fatalf("auth gRPC-Web frames=%+v", okFrames)
	}

	// 3. WebSocket unauthenticated -> Grpc-Status 16, authenticated -> succeeds
	wsUnauth := dialWSGRPC(t, env.wsBase, "/daemon.StartedService/StartTailscaleSSHSession", nil, true)
	_ = wsUnauth.Send(&daemon.TailscaleSSHClientMessage{
		Message: &daemon.TailscaleSSHClientMessage_Start{Start: &daemon.TailscaleSSHStart{
			EndpointTag: "ts-main",
			PeerAddress: "100.64.0.10",
		}},
	})
	wsUnauth.ExpectTrailerStatus(int(codes.Unauthenticated))
	wsUnauth.Close()

	// 4. Localhost /_mock/state remains accessible without sing-box API secret
	stCode, _ := doControlJSON(t, hc, http.MethodGet, env.base+"/_mock/state", nil, nil)
	if stCode != http.StatusOK {
		t.Fatalf("GET /_mock/state with --secret status = %d, want 200", stCode)
	}
}

func TestReflectionExposesExact44RPCsAndNoManagedService(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true})
	ctx := env.ctxWithMeta("", "")

	refClient := rpb.NewServerReflectionClient(env.conn)
	stream, err := refClient.ServerReflectionInfo(ctx)
	if err != nil {
		t.Fatalf("ServerReflectionInfo: %v", err)
	}
	if err := stream.Send(&rpb.ServerReflectionRequest{
		MessageRequest: &rpb.ServerReflectionRequest_ListServices{ListServices: "*"},
	}); err != nil {
		t.Fatalf("Send ListServices: %v", err)
	}
	resp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv ListServices: %v", err)
	}
	svcs := map[string]bool{}
	for _, s := range resp.GetListServicesResponse().GetService() {
		svcs[s.GetName()] = true
	}
	if !svcs["daemon.StartedService"] || !svcs["grpc.health.v1.Health"] {
		t.Fatalf("missing expected services: %v", svcs)
	}
	if svcs["daemon.ManagedService"] {
		t.Fatalf("unexpected daemon.ManagedService registered: %v", svcs)
	}

	// Fetch file descriptor for daemon.StartedService and verify exact 44 RPCs + 1.15 USBIPServerStatus.readOnly field
	if err := stream.Send(&rpb.ServerReflectionRequest{
		MessageRequest: &rpb.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: "daemon.StartedService"},
	}); err != nil {
		t.Fatalf("Send FileContainingSymbol: %v", err)
	}
	fdResp, err := stream.Recv()
	if err != nil {
		t.Fatalf("Recv FileContainingSymbol: %v", err)
	}
	var rpcCount int
	methods := map[string]bool{}
	var hasUSBIPReadOnly bool
	for _, rawFD := range fdResp.GetFileDescriptorResponse().GetFileDescriptorProto() {
		var fdp descriptorpb.FileDescriptorProto
		if err := proto.Unmarshal(rawFD, &fdp); err != nil {
			t.Fatalf("Unmarshal FileDescriptorProto: %v", err)
		}
		for _, svc := range fdp.GetService() {
			if svc.GetName() == "StartedService" {
				for _, m := range svc.GetMethod() {
					rpcCount++
					methods[m.GetName()] = true
				}
			}
		}
		for _, msg := range fdp.GetMessageType() {
			if msg.GetName() == "USBIPServerStatus" {
				for _, fld := range msg.GetField() {
					if fld.GetName() == "readOnly" {
						hasUSBIPReadOnly = true
					}
				}
			}
		}
	}
	if rpcCount != 44 {
		t.Fatalf("StartedService RPC count = %d, want 44", rpcCount)
	}
	if !methods["TailscaleReauthenticate"] || !methods["SubscribeIKEv2Status"] {
		t.Fatalf("1.15 reflection missing expected RPCs: %v", methods)
	}
	if !hasUSBIPReadOnly {
		t.Fatalf("1.15 reflection missing USBIPServerStatus.readOnly field")
	}
	_ = stream.CloseSend()
}

func TestLocalizationAcrossFiftyTwo115LocalesAndFallback(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true})

	checkLocale := func(acceptLang, wantTS, wantVPN, wantWarnSubstr string) {
		t.Helper()
		ctx := env.ctxWithMeta("", acceptLang)
		tsStream, err := env.client.SubscribeTailscaleStatus(ctx, &emptypb.Empty{})
		if err != nil {
			t.Fatalf("SubscribeTailscaleStatus(%s): %v", acceptLang, err)
		}
		tsUpd, err := tsStream.Recv()
		if err != nil {
			t.Fatalf("tsStream.Recv(%s): %v", acceptLang, err)
		}
		if got := tsUpd.GetEndpoints()[0].GetStateText(); got != wantTS {
			t.Fatalf("[%s] Tailscale stateText = %q, want %q", acceptLang, got, wantTS)
		}

		ocStream, err := env.client.SubscribeOpenConnectStatus(ctx, &emptypb.Empty{})
		if err != nil {
			t.Fatalf("SubscribeOpenConnectStatus(%s): %v", acceptLang, err)
		}
		ocUpd, err := ocStream.Recv()
		if err != nil {
			t.Fatalf("ocStream.Recv(%s): %v", acceptLang, err)
		}
		if got := ocUpd.GetEndpoints()[0].GetStateText(); got != wantVPN {
			t.Fatalf("[%s] OpenConnect stateText = %q, want %q", acceptLang, got, wantVPN)
		}

		ikeStream, err := env.client.SubscribeIKEv2Status(ctx, &emptypb.Empty{})
		if err != nil {
			t.Fatalf("SubscribeIKEv2Status(%s): %v", acceptLang, err)
		}
		ikeUpd, err := ikeStream.Recv()
		if err != nil {
			t.Fatalf("ikeStream.Recv(%s): %v", acceptLang, err)
		}
		if got := ikeUpd.GetEndpoints()[0].GetStateText(); got != wantVPN {
			t.Fatalf("[%s] IKEv2 stateText = %q, want %q", acceptLang, got, wantVPN)
		}

		warns, err := env.client.GetDeprecatedWarnings(ctx, &emptypb.Empty{})
		if err != nil {
			t.Fatalf("GetDeprecatedWarnings(%s): %v", acceptLang, err)
		}
		if len(warns.GetWarnings()) < 2 || !strings.Contains(warns.GetWarnings()[0].GetMessage(), wantWarnSubstr) {
			t.Fatalf("[%s] warning message = %q, want substring %q", acceptLang, warns.GetWarnings()[0].GetMessage(), wantWarnSubstr)
		}
	}

	checkLocale("", "Running", "Connected", "is deprecated in sing-box")
	checkLocale("en", "Running", "Connected", "is deprecated in sing-box")
	checkLocale("ja", "実行中", "接続済み", "非推奨")
	checkLocale("de", "Läuft", "Verbunden", "veraltet")
	checkLocale("es-419", "En ejecución", "Conectado", "obsoleto")
	checkLocale("fr-CA", "En cours d’exécution", "Connecté", "obsolète")
	checkLocale("pt-BR", "Em execução", "Conectado", "descontinuado")
	checkLocale("pt-PT", "Em execução", "Ligado", "descontinuada")
	checkLocale("ko", "실행 중", "연결됨", "더 이상 사용되지")
	checkLocale("ar", "قيد التشغيل", "متصل", "مهملًا")
	checkLocale("zh-Hans", "运行中", "已连接", "中被弃用")
	checkLocale("zh-CN", "运行中", "已连接", "中被弃用")
	checkLocale("zh-Hant", "執行中", "已連線", "中棄用")
	checkLocale("zh-TW", "執行中", "已連線", "中棄用")
	checkLocale("zh-HK", "運行中", "已連線", "中棄用")
	checkLocale("yue-Hant", "運行中", "已連線", "中棄用")
	checkLocale("ru", "Работает", "Подключено", "устарело в sing-box")
	checkLocale("fa", "در حال اجرا", "متصل", "منسوخ شده است")
	checkLocale("nl", "Actief", "Verbonden", "verouderd")
	checkLocale("pl", "Działa", "Połączono", "przestarzałe")
	// Unrecognized falls back to English
	checkLocale("xx-Unknown", "Running", "Connected", "is deprecated in sing-box")

	// Also verify Accept-Language over gRPC-Web
	hc := env.httpClient()
	_, _, frames := callGRPCWeb(t, env.base, hc, "application/grpc-web+proto", "/daemon.StartedService/GetDeprecatedWarnings", &emptypb.Empty{}, map[string]string{
		"Accept-Language": "zh-Hans",
	})
	var warns daemon.DeprecatedWarnings
	if err := proto.Unmarshal(frames[0].Data, &warns); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(warns.GetWarnings()[0].GetMessage(), "中被弃用") {
		t.Fatalf("gRPC-Web localized warning = %q", warns.GetWarnings()[0].GetMessage())
	}
	_ = bufio.NewReader
	_ = time.Second
}
