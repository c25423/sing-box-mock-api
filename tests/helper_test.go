package tests

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/control"
	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/fault"
	"github.com/c25423/sing-box-mock-api/internal/rpc"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"github.com/c25423/sing-box-mock-api/internal/transport"
	"github.com/coder/websocket"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type testEnvConfig struct {
	ListenAddr   string
	Secret       string
	MockSecret   string
	Scenario     string
	Fixture      *state.Fixture
	Seed         int64
	Static       bool
	FastTests    bool
	DashboardDir string
	TLSSelfSign  bool
	DisableMock  bool
}

type testEnv struct {
	t      *testing.T
	engine *state.StateEngine
	faults *fault.Store
	grpc   *grpc.Server
	server *transport.Server
	addr   string
	base   string
	wsBase string
	conn   *grpc.ClientConn
	client daemon.StartedServiceClient
}

func startTestEnv(t *testing.T, cfg testEnvConfig) *testEnv {
	t.Helper()
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.Scenario == "" {
		cfg.Scenario = "full"
	}
	if cfg.Seed == 0 {
		cfg.Seed = 1
	}

	engine, err := state.NewStateEngine(state.EngineOptions{
		VersionString: "1.14.9-mock",
		APIVersion:    4,
		Secret:        cfg.Secret,
		Scenario:      cfg.Scenario,
		Fixture:       cfg.Fixture,
		Seed:          cfg.Seed,
		Static:        cfg.Static,
		FastTests:     cfg.FastTests,
	})
	if err != nil {
		t.Fatalf("NewStateEngine: %v", err)
	}
	engine.Start()

	faults := fault.NewStore()
	grpcSrv := rpc.NewGRPCServer(engine, faults)

	var ctrl http.Handler
	if !cfg.DisableMock {
		ctrl = control.NewHandler(control.Options{
			Engine:     engine,
			Faults:     faults,
			MockSecret: cfg.MockSecret,
		})
	}

	srv, err := transport.NewServer(transport.ServerOptions{
		ListenAddr:          cfg.ListenAddr,
		GRPCServer:          grpcSrv,
		ControlHandler:      ctrl,
		DashboardDir:        cfg.DashboardDir,
		CORSOrigins:         []string{"*"},
		AllowPrivateNetwork: true,
		TLSSelfSigned:       cfg.TLSSelfSign,
	})
	if err != nil {
		grpcSrv.Stop()
		engine.Close()
		t.Fatalf("transport.NewServer: %v", err)
	}
	go func() {
		_ = srv.Serve()
	}()

	scheme := "http"
	wsScheme := "ws"
	var dialOpt grpc.DialOption
	if cfg.TLSSelfSign {
		scheme = "https"
		wsScheme = "wss"
		dialOpt = grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{InsecureSkipVerify: true}))
	} else {
		dialOpt = grpc.WithTransportCredentials(insecure.NewCredentials())
	}

	addr := srv.Addr()
	conn, err := grpc.NewClient(addr, dialOpt)
	if err != nil {
		_ = srv.Close()
		grpcSrv.Stop()
		engine.Close()
		t.Fatalf("grpc.NewClient: %v", err)
	}

	env := &testEnv{
		t:      t,
		engine: engine,
		faults: faults,
		grpc:   grpcSrv,
		server: srv,
		addr:   addr,
		base:   scheme + "://" + addr,
		wsBase: wsScheme + "://" + addr,
		conn:   conn,
		client: daemon.NewStartedServiceClient(conn),
	}

	t.Cleanup(func() {
		_ = conn.Close()
		_ = srv.Close()
		grpcSrv.Stop()
		engine.Close()
	})
	return env
}

func (e *testEnv) httpClient() *http.Client {
	if e.server.TLSEnabled() {
		return &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func (e *testEnv) ctxWithMeta(secret, lang string) context.Context {
	ctx, _ := context.WithTimeout(context.Background(), 10*time.Second)
	var kv []string
	if secret != "" {
		kv = append(kv, "authorization", "Bearer "+secret)
	}
	if lang != "" {
		kv = append(kv, "accept-language", lang)
	}
	if len(kv) > 0 {
		return metadata.AppendToOutgoingContext(ctx, kv...)
	}
	return ctx
}

type grpcWebFrame struct {
	IsTrailer bool
	Data      []byte
	Trailers  http.Header
}

func encodeGRPCFrame(msg proto.Message) []byte {
	b, _ := proto.Marshal(msg)
	out := make([]byte, 5+len(b))
	out[0] = 0
	binary.BigEndian.PutUint32(out[1:5], uint32(len(b)))
	copy(out[5:], b)
	return out
}

func callGRPCWeb(
	t *testing.T,
	baseURL string,
	httpClient *http.Client,
	contentType string,
	methodPath string,
	req proto.Message,
	headers map[string]string,
) (int, http.Header, []grpcWebFrame) {
	t.Helper()
	rawFrame := encodeGRPCFrame(req)
	var bodyBytes []byte
	if strings.HasPrefix(contentType, "application/grpc-web-text") {
		bodyBytes = []byte(base64.StdEncoding.EncodeToString(rawFrame))
	} else {
		bodyBytes = rawFrame
	}
	httpReq, err := http.NewRequest(http.MethodPost, baseURL+methodPath, bytes.NewReader(bodyBytes))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	httpReq.Header.Set("Content-Type", contentType)
	httpReq.Header.Set("X-Grpc-Web", "1")
	for k, v := range headers {
		httpReq.Header.Set(k, v)
	}
	resp, err := httpClient.Do(httpReq)
	if err != nil {
		t.Fatalf("httpClient.Do(%s): %v", methodPath, err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	var decoded []byte
	if strings.HasPrefix(contentType, "application/grpc-web-text") {
		decoded, err = decodeGRPCWebText(string(respBody))
		if err != nil {
			t.Fatalf("base64 decode (%q): %v", string(respBody), err)
		}
	} else {
		decoded = respBody
	}
	frames := parseGRPCWebFrames(t, decoded)
	return resp.StatusCode, resp.Header, frames
}

func decodeGRPCWebText(encoded string) ([]byte, error) {
	// application/grpc-web-text consists of concatenated base64 chunks,
	// each padded with '=' / '==' at flush boundaries.
	var out []byte
	i := 0
	for i < len(encoded) {
		eqIdx := strings.IndexByte(encoded[i:], '=')
		var chunk string
		if eqIdx == -1 {
			chunk = encoded[i:]
			i = len(encoded)
		} else {
			end := i + eqIdx + 1
			for end < len(encoded) && encoded[end] == '=' {
				end++
			}
			chunk = encoded[i:end]
			i = end
		}
		b, err := base64.StdEncoding.DecodeString(chunk)
		if err != nil {
			return nil, err
		}
		out = append(out, b...)
	}
	return out, nil
}

func parseGRPCWebFrames(t *testing.T, data []byte) []grpcWebFrame {
	t.Helper()
	var frames []grpcWebFrame
	for len(data) > 0 {
		if len(data) < 5 {
			t.Fatalf("truncated gRPC-Web frame header: %d bytes", len(data))
		}
		flag := data[0]
		length := binary.BigEndian.Uint32(data[1:5])
		if uint32(len(data)-5) < length {
			t.Fatalf("truncated gRPC-Web frame payload: need %d, got %d", length, len(data)-5)
		}
		payload := data[5 : 5+length]
		data = data[5+length:]
		if flag&0x80 != 0 {
			reader := textproto.NewReader(bufio.NewReader(io.MultiReader(bytes.NewReader(payload), strings.NewReader("\r\n"))))
			hdr, err := reader.ReadMIMEHeader()
			if err != nil {
				t.Fatalf("ReadMIMEHeader: %v (payload=%q)", err, string(payload))
			}
			frames = append(frames, grpcWebFrame{
				IsTrailer: true,
				Trailers:  http.Header(hdr),
			})
		} else {
			frames = append(frames, grpcWebFrame{
				IsTrailer: false,
				Data:      payload,
			})
		}
	}
	return frames
}

type wsGRPCClient struct {
	t      *testing.T
	conn   *websocket.Conn
	ctx    context.Context
	cancel context.CancelFunc
	buf    []byte
}

func dialWSGRPC(t *testing.T, wsBase, methodPath string, headers map[string]string, tlsSkipVerify bool) *wsGRPCClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	var httpCl *http.Client
	if tlsSkipVerify {
		httpCl = &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		}
	}
	conn, _, err := websocket.Dial(ctx, wsBase+methodPath, &websocket.DialOptions{
		Subprotocols: []string{"grpc-websockets"},
		HTTPClient:   httpCl,
	})
	if err != nil {
		cancel()
		t.Fatalf("websocket.Dial(%s): %v", methodPath, err)
	}
	conn.SetReadLimit(1 << 22)

	var hdrBuf bytes.Buffer
	hdrBuf.WriteString("content-type: application/grpc-web+proto\r\nx-grpc-web: 1\r\n")
	for k, v := range headers {
		hdrBuf.WriteString(k + ": " + v + "\r\n")
	}
	if err := conn.Write(ctx, websocket.MessageBinary, hdrBuf.Bytes()); err != nil {
		cancel()
		_ = conn.CloseNow()
		t.Fatalf("ws write initial headers: %v", err)
	}
	c := &wsGRPCClient{
		t:      t,
		conn:   conn,
		ctx:    ctx,
		cancel: cancel,
	}
	t.Cleanup(func() { c.CloseNow() })
	return c
}

func (c *wsGRPCClient) Send(msg proto.Message) error {
	b, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	frame := make([]byte, 6+len(b))
	frame[0] = 0x00
	frame[1] = 0x00
	binary.BigEndian.PutUint32(frame[2:6], uint32(len(b)))
	copy(frame[6:], b)
	return c.conn.Write(c.ctx, websocket.MessageBinary, frame)
}

func (c *wsGRPCClient) SendHalfClose() error {
	return c.conn.Write(c.ctx, websocket.MessageBinary, []byte{0x01})
}

func (c *wsGRPCClient) Close() {
	_ = c.conn.Close(websocket.StatusNormalClosure, "")
	c.cancel()
}

func (c *wsGRPCClient) CloseNow() {
	_ = c.conn.CloseNow()
	c.cancel()
}

// ReadNext reads the next gRPC-Web frame (header metadata, data, or trailer metadata).
// Returns (frame, io.EOF) when WebSocket closes cleanly.
func (c *wsGRPCClient) ReadNext() (grpcWebFrame, error) {
	for {
		if len(c.buf) >= 5 {
			flag := c.buf[0]
			length := binary.BigEndian.Uint32(c.buf[1:5])
			if uint32(len(c.buf)-5) >= length {
				payload := append([]byte(nil), c.buf[5:5+length]...)
				c.buf = c.buf[5+length:]
				if flag&0x80 != 0 {
					reader := textproto.NewReader(bufio.NewReader(io.MultiReader(bytes.NewReader(payload), strings.NewReader("\r\n"))))
					hdr, err := reader.ReadMIMEHeader()
					if err != nil {
						return grpcWebFrame{}, fmt.Errorf("parse ws metadata: %w", err)
					}
					return grpcWebFrame{IsTrailer: true, Trailers: http.Header(hdr)}, nil
				}
				return grpcWebFrame{IsTrailer: false, Data: payload}, nil
			}
		}
		_, data, err := c.conn.Read(c.ctx)
		if err != nil {
			return grpcWebFrame{}, err
		}
		c.buf = append(c.buf, data...)
	}
}

func (c *wsGRPCClient) ExpectNextData(dst proto.Message) {
	c.t.Helper()
	for {
		f, err := c.ReadNext()
		if err != nil {
			c.t.Fatalf("ExpectNextData: %v", err)
		}
		if f.IsTrailer {
			// Skip initial response headers without grpc-status
			if f.Trailers.Get("Grpc-Status") == "" {
				continue
			}
			c.t.Fatalf("unexpected trailer before data: %v", f.Trailers)
		}
		if err := proto.Unmarshal(f.Data, dst); err != nil {
			c.t.Fatalf("proto.Unmarshal: %v", err)
		}
		return
	}
}

func (c *wsGRPCClient) ExpectTrailerStatus(wantCode int) http.Header {
	c.t.Helper()
	for {
		f, err := c.ReadNext()
		if err != nil {
			c.t.Fatalf("ExpectTrailerStatus(%d): %v", wantCode, err)
		}
		if !f.IsTrailer {
			continue
		}
		statusStr := f.Trailers.Get("Grpc-Status")
		if statusStr == "" {
			continue
		}
		got, err := strconv.Atoi(statusStr)
		if err != nil {
			c.t.Fatalf("invalid Grpc-Status %q: %v", statusStr, err)
		}
		if got != wantCode {
			c.t.Fatalf("Grpc-Status = %d (msg=%q), want %d", got, f.Trailers.Get("Grpc-Message"), wantCode)
		}
		return f.Trailers
	}
}

func doControlJSON(t *testing.T, client *http.Client, method, url string, body any, headers map[string]string) (int, map[string]any) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("unmarshal control response %q: %v", string(raw), err)
		}
	}
	return resp.StatusCode, out
}
