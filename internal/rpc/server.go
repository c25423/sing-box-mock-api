package rpc

import (
	"context"
	"strings"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/fault"
	"github.com/c25423/sing-box-mock-api/internal/locale"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
)

// StartedService implements all 44 RPCs of sing-box 1.15 daemon.StartedService.
type StartedService struct {
	daemon.UnimplementedStartedServiceServer
	engine *state.StateEngine
}

// NewStartedService constructs a StartedService backed by engine.
func NewStartedService(engine *state.StateEngine) *StartedService {
	return &StartedService{engine: engine}
}

// NewGRPCServer builds the gRPC server registering daemon.StartedService,
// grpc.health.v1.Health, and Server Reflection (and explicitly NOT ManagedService).
func NewGRPCServer(engine *state.StateEngine, faults *fault.Store) *grpc.Server {
	var unaryInterceptors []grpc.UnaryServerInterceptor
	var streamInterceptors []grpc.StreamServerInterceptor

	unaryInterceptors = append(unaryInterceptors, newUnaryAuthInterceptor(engine), unaryLocaleInterceptor)
	streamInterceptors = append(streamInterceptors, newStreamAuthInterceptor(engine), streamLocaleInterceptor)
	if faults != nil {
		unaryInterceptors = append(unaryInterceptors, faults.UnaryInterceptor())
		streamInterceptors = append(streamInterceptors, faults.StreamInterceptor())
	}

	server := grpc.NewServer(
		grpc.ChainUnaryInterceptor(unaryInterceptors...),
		grpc.ChainStreamInterceptor(streamInterceptors...),
	)
	svc := NewStartedService(engine)
	daemon.RegisterStartedServiceServer(server, svc)

	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(daemon.StartedService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(server, healthServer)

	reflection.Register(server)
	return server
}

func newUnaryAuthInterceptor(engine *state.StateEngine) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := authenticate(ctx, engine.Secret()); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

func newStreamAuthInterceptor(engine *state.StateEngine) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := authenticate(ss.Context(), engine.Secret()); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

func authenticate(ctx context.Context, secret string) error {
	if secret == "" {
		return nil
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}
	values := md.Get("authorization")
	if len(values) == 0 {
		return status.Error(codes.Unauthenticated, "missing authorization")
	}
	token, isBearer := strings.CutPrefix(values[0], "Bearer ")
	if !isBearer || token != secret {
		return status.Error(codes.Unauthenticated, "invalid authorization")
	}
	return nil
}

func contextWithLocale(ctx context.Context) context.Context {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ctx
	}
	for _, lang := range md.Get("accept-language") {
		if localizedCtx, matched := locale.ContextWithLocale(ctx, lang); matched {
			return localizedCtx
		}
	}
	return ctx
}

func unaryLocaleInterceptor(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return handler(contextWithLocale(ctx), req)
}

func streamLocaleInterceptor(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	return handler(srv, &localeServerStream{
		ServerStream: ss,
		ctx:          contextWithLocale(ss.Context()),
	})
}

type localeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *localeServerStream) Context() context.Context {
	return s.ctx
}

func (s *StartedService) requireStarted(ctx context.Context) error {
	ch, unsub := s.engine.ServiceStatusBroadcaster.Subscribe()
	defer unsub()
	for {
		st := s.engine.GetServiceStatus()
		switch st.Status {
		case daemon.ServiceStatus_STARTED:
			return nil
		case daemon.ServiceStatus_STARTING, daemon.ServiceStatus_STOPPING:
		case daemon.ServiceStatus_FATAL:
			msg := st.ErrorMessage
			if msg == "" {
				msg = "service entered fatal state"
			}
			return status.Error(codes.FailedPrecondition, msg)
		default:
			return status.Error(codes.FailedPrecondition, "service is not started")
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-ch:
		}
	}
}
