package transport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/state"
	"github.com/sagernet/cors"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/h2c"
	"google.golang.org/grpc"
)

// ServerOptions configures the single-port HTTP/2 + gRPC-Web + WebSocket + Control server.
type ServerOptions struct {
	ListenAddr          string
	GRPCServer          *grpc.Server
	ControlHandler      http.Handler
	DashboardDir        string
	CORSOrigins         []string
	AllowPrivateNetwork bool
	TLSCertFile         string
	TLSKeyFile          string
	TLSSelfSigned       bool
}

// Server wraps the single-port listener and HTTP/gRPC multiplexer.
type Server struct {
	httpServer *http.Server
	listener   net.Listener
	tlsEnabled bool
	addr       string
}

// NewServer constructs and binds a single-port multiplexer server.
func NewServer(opts ServerOptions) (*Server, error) {
	if opts.ListenAddr == "" {
		opts.ListenAddr = "127.0.0.1:9091"
	}
	allowedOrigins := opts.CORSOrigins
	if len(allowedOrigins) == 0 {
		allowedOrigins = []string{"*"}
	}

	corsHandler := cors.New(cors.Options{
		AllowedOrigins: allowedOrigins,
		AllowedMethods: []string{
			http.MethodGet,
			http.MethodPost,
			http.MethodOptions,
			http.MethodDelete,
			http.MethodPut,
			http.MethodPatch,
		},
		AllowedHeaders: []string{
			"Content-Type",
			"Authorization",
			"X-Grpc-Web",
			"X-User-Agent",
			"Grpc-Timeout",
			"Accept-Language",
			"Grpc-Encoding",
			"Grpc-Accept-Encoding",
		},
		ExposedHeaders: []string{
			"Grpc-Status",
			"Grpc-Message",
			"Grpc-Status-Details-Bin",
		},
		AllowPrivateNetwork: opts.AllowPrivateNetwork,
		MaxAge:              300,
	})

	mux := &multiplexHandler{
		grpcServer:     opts.GRPCServer,
		controlHandler: opts.ControlHandler,
	}
	if opts.DashboardDir != "" {
		mux.dashboardServer = http.StripPrefix("/dashboard/", http.FileServer(http.Dir(opts.DashboardDir)))
		mux.hasDashboard = true
	}

	var rootHandler http.Handler = corsHandler.Handler(mux)

	var tlsCfg *tls.Config
	if opts.TLSCertFile != "" || opts.TLSKeyFile != "" {
		if opts.TLSCertFile == "" || opts.TLSKeyFile == "" {
			return nil, fmt.Errorf("both --tls-cert and --tls-key must be specified together")
		}
		cert, err := tls.LoadX509KeyPair(opts.TLSCertFile, opts.TLSKeyFile)
		if err != nil {
			return nil, fmt.Errorf("load TLS keypair: %w", err)
		}
		tlsCfg = &tls.Config{
			Certificates: []tls.Certificate{cert},
			NextProtos:   []string{http2.NextProtoTLS, "http/1.1"},
			MinVersion:   tls.VersionTLS12,
		}
	} else if opts.TLSSelfSigned {
		certPEM, keyPEM, err := state.GenerateSelfSignedCert(
			[]string{"localhost"},
			[]net.IP{net.ParseIP("127.0.0.1"), net.IPv6loopback},
			365*24*time.Hour,
		)
		if err != nil {
			return nil, fmt.Errorf("generate self-signed certificate: %w", err)
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, fmt.Errorf("parse self-signed certificate: %w", err)
		}
		tlsCfg = &tls.Config{
			Certificates: []tls.Certificate{cert},
			NextProtos:   []string{http2.NextProtoTLS, "http/1.1"},
			MinVersion:   tls.VersionTLS12,
		}
	}

	if tlsCfg == nil {
		rootHandler = h2c.NewHandler(rootHandler, &http2.Server{})
	}

	httpSrv := &http.Server{
		Handler:           rootHandler,
		ReadHeaderTimeout: 30 * time.Second,
	}
	if tlsCfg != nil {
		if err := http2.ConfigureServer(httpSrv, &http2.Server{}); err != nil {
			return nil, fmt.Errorf("configure HTTP/2 server: %w", err)
		}
	}

	ln, err := net.Listen("tcp", opts.ListenAddr)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", opts.ListenAddr, err)
	}
	actualAddr := ln.Addr().String()
	if tlsCfg != nil {
		ln = tls.NewListener(ln, tlsCfg)
	}

	return &Server{
		httpServer: httpSrv,
		listener:   ln,
		tlsEnabled: tlsCfg != nil,
		addr:       actualAddr,
	}, nil
}

// Addr returns the bound listener address.
func (s *Server) Addr() string {
	return s.addr
}

// TLSEnabled reports whether TLS is active.
func (s *Server) TLSEnabled() bool {
	return s.tlsEnabled
}

// Serve runs the HTTP/gRPC server until closed or an unrecoverable error occurs.
func (s *Server) Serve() error {
	err := s.httpServer.Serve(s.listener)
	if err == http.ErrServerClosed {
		return nil
	}
	return err
}

// Shutdown gracefully stops the HTTP server.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

// Close immediately closes the server and listener.
func (s *Server) Close() error {
	return s.httpServer.Close()
}

type multiplexHandler struct {
	grpcServer      *grpc.Server
	controlHandler  http.Handler
	dashboardServer http.Handler
	hasDashboard    bool
}

func (m *multiplexHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	// 1. Mock control endpoints evaluated before static dashboard fallback
	if path == "/_mock" || strings.HasPrefix(path, "/_mock/") {
		if m.controlHandler != nil {
			m.controlHandler.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"mock control API is disabled"}`))
		return
	}

	contentType := r.Header.Get("Content-Type")
	switch {
	// 2. gRPC-Web over WebSocket
	case isWebSocketGRPCRequest(r):
		serveWebSocket(m.grpcServer, w, r)

	// 3. gRPC-Web over HTTP POST (binary + base64 text)
	case r.Method == http.MethodPost && strings.HasPrefix(contentType, contentTypeGRPCWeb):
		serveGRPCWeb(m.grpcServer, w, r)

	// 4. Native gRPC over HTTP/2 (h2 / h2c)
	case r.ProtoMajor == 2 && strings.HasPrefix(contentType, contentTypeGRPC):
		m.grpcServer.ServeHTTP(w, r)

	// 5. Optional static dashboard hosting (/dashboard/)
	case m.hasDashboard:
		if strings.HasPrefix(path, "/dashboard/") {
			m.dashboardServer.ServeHTTP(w, r)
			return
		}
		http.Redirect(w, r, "/dashboard/", http.StatusFound)

	// 6. Clean root probe response when --dashboard-dir is not set
	case path == "/" && (r.Method == http.MethodGet || r.Method == http.MethodHead):
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte("sing-box mock API\n"))
		}

	default:
		http.NotFound(w, r)
	}
}
