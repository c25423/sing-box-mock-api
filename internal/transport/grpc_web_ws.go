package transport

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/textproto"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"golang.org/x/net/http/httpguts"
	"google.golang.org/grpc"
)

const (
	webSocketSubprotocol  = "grpc-websockets"
	webSocketReadLimit    = 1 << 22 // 4 MiB
	webSocketPingInterval = 30 * time.Second
)

func isWebSocketGRPCRequest(r *http.Request) bool {
	return httpguts.HeaderValuesContainsToken(r.Header.Values("Upgrade"), "websocket") &&
		httpguts.HeaderValuesContainsToken(r.Header.Values("Sec-Websocket-Protocol"), webSocketSubprotocol)
}

func serveWebSocket(grpcServer *grpc.Server, w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{webSocketSubprotocol},
		InsecureSkipVerify: true,
	})
	if err != nil {
		return
	}
	conn.SetReadLimit(webSocketReadLimit)

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	msgType, firstMsg, err := conn.Read(ctx)
	if err != nil || msgType != websocket.MessageBinary {
		_ = conn.CloseNow()
		return
	}

	header, err := parseWebSocketHeader(firstMsg)
	if err != nil {
		_ = conn.CloseNow()
		return
	}
	contentType := header.Get("Content-Type")
	if contentType == "" {
		header.Set("Content-Type", contentTypeGRPC)
	} else {
		header.Set("Content-Type", strings.Replace(contentType, contentTypeGRPCWeb, contentTypeGRPC, 1))
	}
	header.Del("Content-Length")

	response := newWebSocketResponseWriter(ctx, conn)
	grpcReq := r.WithContext(ctx)
	grpcReq.Method = http.MethodPost
	grpcReq.ProtoMajor = 2
	grpcReq.ProtoMinor = 0
	grpcReq.Header = header
	grpcReq.Body = &webSocketBodyReader{
		ctx:      ctx,
		cancel:   cancel,
		conn:     conn,
		response: response,
	}

	go keepWebSocketAlive(ctx, conn)
	grpcServer.ServeHTTP(response, grpcReq)
	response.finishAndClose()
}

func parseWebSocketHeader(content []byte) (http.Header, error) {
	reader := textproto.NewReader(bufio.NewReader(io.MultiReader(bytes.NewReader(content), strings.NewReader("\r\n"))))
	mimeHeader, err := reader.ReadMIMEHeader()
	if err != nil {
		return nil, err
	}
	return http.Header(mimeHeader), nil
}

func keepWebSocketAlive(ctx context.Context, conn *websocket.Conn) {
	ticker := time.NewTicker(webSocketPingInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := conn.Ping(ctx); err != nil {
				return
			}
		}
	}
}

type webSocketResponseWriter struct {
	ctx           context.Context
	conn          *websocket.Conn
	mu            sync.Mutex
	header        http.Header
	flushedHeader map[string]bool
	wroteHeaders  bool
	wroteTrailers bool
	closed        bool
}

func newWebSocketResponseWriter(ctx context.Context, conn *websocket.Conn) *webSocketResponseWriter {
	return &webSocketResponseWriter{
		ctx:           ctx,
		conn:          conn,
		header:        make(http.Header),
		flushedHeader: make(map[string]bool),
	}
}

func (w *webSocketResponseWriter) Header() http.Header {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.header
}

func (w *webSocketResponseWriter) Write(content []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.wroteHeaders {
		w.writeInitialHeaderFrameLocked()
	}
	if err := w.conn.Write(w.ctx, websocket.MessageBinary, content); err != nil {
		return 0, err
	}
	return len(content), nil
}

func (w *webSocketResponseWriter) WriteHeader(_ int) {
	w.mu.Lock()
	if !w.wroteHeaders {
		w.writeInitialHeaderFrameLocked()
	}
	w.mu.Unlock()
}

func (w *webSocketResponseWriter) Flush() {}

func (w *webSocketResponseWriter) writeInitialHeaderFrameLocked() {
	if w.wroteHeaders {
		return
	}
	w.wroteHeaders = true
	headerFrame := make(http.Header)
	for key, values := range w.header {
		if strings.HasPrefix(key, http.TrailerPrefix) {
			continue
		}
		canonicalKey := http.CanonicalHeaderKey(key)
		if canonicalKey == "Trailer" || isGRPCTrailerKey(canonicalKey) {
			continue
		}
		w.flushedHeader[strings.ToLower(canonicalKey)] = true
		headerFrame[canonicalKey] = append([]string(nil), values...)
	}
	if headerFrame.Get("Content-Type") == "" {
		headerFrame.Set("Content-Type", contentTypeGRPC)
		w.flushedHeader["content-type"] = true
	}
	w.writeHeaderFrameLocked(headerFrame)
}

func (w *webSocketResponseWriter) writeHeaderFrameLocked(header http.Header) {
	var buf bytes.Buffer
	_ = header.Write(&buf)
	frame := make([]byte, 0, 5+buf.Len())
	frame = append(frame, webMetadataFrameHeader(buf.Len())...)
	frame = append(frame, buf.Bytes()...)
	_ = w.conn.Write(w.ctx, websocket.MessageBinary, frame)
}

func (w *webSocketResponseWriter) writeTrailerFrameLocked() {
	if w.wroteTrailers {
		return
	}
	w.wroteTrailers = true
	trailerHeader := make(http.Header)
	for key, values := range w.header {
		lowerKey := strings.ToLower(strings.TrimPrefix(key, http.TrailerPrefix))
		if lowerKey == "trailer" || w.flushedHeader[lowerKey] {
			continue
		}
		trailerHeader[lowerKey] = append([]string(nil), values...)
	}
	if len(trailerHeader["grpc-status"]) == 0 {
		trailerHeader["grpc-status"] = []string{"0"}
	}
	w.writeHeaderFrameLocked(trailerHeader)
}

func (w *webSocketResponseWriter) finishAndClose() {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.writeTrailerFrameLocked()
	w.closed = true
	conn := w.conn
	w.mu.Unlock()
	_ = conn.Close(websocket.StatusNormalClosure, "")
}

type webSocketBodyReader struct {
	ctx       context.Context
	cancel    context.CancelFunc
	conn      *websocket.Conn
	response  *webSocketResponseWriter
	remaining []byte
	halfClose sync.Once
}

func (r *webSocketBodyReader) Read(buffer []byte) (int, error) {
	if len(r.remaining) > 0 {
		n := copy(buffer, r.remaining)
		r.remaining = r.remaining[n:]
		return n, nil
	}
	for {
		msgType, payload, err := r.conn.Read(r.ctx)
		if err != nil {
			r.cancel()
			return 0, io.EOF
		}
		if msgType != websocket.MessageBinary {
			return 0, errors.New("unexpected non-binary websocket message")
		}
		if len(payload) == 0 {
			continue
		}
		if payload[0] == 1 {
			// Explicit improbable-eng/grpc-web half-close frame [0x01].
			r.halfClose.Do(func() {
				go r.waitForClose()
			})
			return 0, io.EOF
		}
		content := payload[1:]
		if len(content) == 0 {
			continue
		}
		n := copy(buffer, content)
		r.remaining = content[n:]
		return n, nil
	}
}

func (r *webSocketBodyReader) waitForClose() {
	for {
		if _, _, err := r.conn.Read(r.ctx); err != nil {
			r.cancel()
			return
		}
	}
}

func (r *webSocketBodyReader) Close() error {
	r.response.finishAndClose()
	return nil
}
