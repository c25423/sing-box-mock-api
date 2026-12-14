package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/control"
	"github.com/c25423/sing-box-mock-api/internal/fault"
	"github.com/c25423/sing-box-mock-api/internal/rpc"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"github.com/c25423/sing-box-mock-api/internal/transport"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "sing-box-mock-api: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("sing-box-mock-api", flag.ContinueOnError)

	listenAddr := fs.String("listen", "127.0.0.1:9091", "Listen address and port")
	secret := fs.String("secret", "", "Optional sing-box API Bearer secret")
	scenario := fs.String("scenario", "full", "Initial built-in scenario (full, minimal, auth-challenges, degraded, empty)")
	fixturePath := fs.String("fixture", "", "Optional JSON fixture file overriding/seeding scenario state")
	seed := fs.Int64("seed", 1, "PRNG seed for reproducible initial data and simulation")
	staticMode := fs.Bool("static", false, "Freeze background simulation timers (deterministic mode for E2E tests)")
	fastTests := fs.Bool("fast-tests", false, "Accelerate Network Quality, STUN, URLTest, and Ping timings")
	versionString := fs.String("version-string", "1.15.0-mock", "Reported Version.version string (apiVersion remains 5)")
	dashboardDir := fs.String("dashboard-dir", "", "Optional local static directory served at /dashboard/")
	tlsSelfSigned := fs.Bool("tls-self-signed", false, "Enable HTTPS/WSS with an auto-generated self-signed certificate")
	tlsCert := fs.String("tls-cert", "", "Enable HTTPS/WSS with an explicit TLS certificate PEM file")
	tlsKey := fs.String("tls-key", "", "Enable HTTPS/WSS with an explicit TLS private key PEM file")
	corsOrigin := fs.String("cors-origin", "*", "Comma-separated list of allowed CORS origins")
	noMockControl := fs.Bool("no-mock-control", false, "Completely disable /_mock/* endpoints")
	allowRemoteMockControl := fs.Bool("allow-remote-mock-control", false, "Allow /_mock/* when listening on a non-loopback address")
	mockSecret := fs.String("mock-secret", "", "Optional separate Bearer secret specifically for /_mock/*")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if !state.IsValidScenario(*scenario) {
		return fmt.Errorf("invalid --scenario %q (valid: %s)", *scenario, strings.Join(state.ScenarioNames, ", "))
	}

	var fixture *state.Fixture
	if *fixturePath != "" {
		f, err := state.ParseFixtureFile(*fixturePath)
		if err != nil {
			return err
		}
		fixture = f
	}

	if *dashboardDir != "" {
		info, err := os.Stat(*dashboardDir)
		if err != nil {
			return fmt.Errorf("invalid --dashboard-dir %q: %w", *dashboardDir, err)
		}
		if !info.IsDir() {
			return fmt.Errorf("invalid --dashboard-dir %q: not a directory", *dashboardDir)
		}
	}

	if (*tlsCert == "") != (*tlsKey == "") {
		return fmt.Errorf("both --tls-cert and --tls-key must be provided together")
	}

	var corsOrigins []string
	for _, part := range strings.Split(*corsOrigin, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			corsOrigins = append(corsOrigins, trimmed)
		}
	}

	engine, err := state.NewStateEngine(state.EngineOptions{
		VersionString: *versionString,
		APIVersion:    5,
		Secret:        *secret,
		Scenario:      *scenario,
		Fixture:       fixture,
		Seed:          *seed,
		Static:        *staticMode,
		FastTests:     *fastTests,
	})
	if err != nil {
		return err
	}
	engine.Start()
	defer engine.Close()

	faults := fault.NewStore()
	grpcServer := rpc.NewGRPCServer(engine, faults)
	defer grpcServer.Stop()

	mockEnabled := !*noMockControl && (control.IsLoopbackListenAddr(*listenAddr) || *allowRemoteMockControl || *mockSecret != "")
	var ctrlHandler http.Handler
	if mockEnabled {
		ctrlHandler = control.NewHandler(control.Options{
			Engine:     engine,
			Faults:     faults,
			MockSecret: *mockSecret,
		})
	}

	srv, err := transport.NewServer(transport.ServerOptions{
		ListenAddr:          *listenAddr,
		GRPCServer:          grpcServer,
		ControlHandler:      ctrlHandler,
		DashboardDir:        *dashboardDir,
		CORSOrigins:         corsOrigins,
		AllowPrivateNetwork: true,
		TLSCertFile:         *tlsCert,
		TLSKeyFile:          *tlsKey,
		TLSSelfSigned:       *tlsSelfSigned,
	})
	if err != nil {
		return err
	}

	scheme := "http"
	if srv.TLSEnabled() {
		scheme = "https"
	}
	modeStr := "live"
	if *staticMode {
		modeStr = "static"
	}
	mockStr := "disabled"
	if mockEnabled {
		mockStr = fmt.Sprintf("%s://%s/_mock/", scheme, srv.Addr())
	}

	fmt.Printf("sing-box 1.15 mock API listening on %s://%s (apiVersion=5, version=%s, scenario=%s, seed=%d, mode=%s, mock=%s)\n",
		scheme, srv.Addr(), *versionString, *scenario, *seed, modeStr, mockStr)

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve()
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-errCh:
		return err
	case <-sigCtx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
		grpcServer.GracefulStop()
		return nil
	}
}
