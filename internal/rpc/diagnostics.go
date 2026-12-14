package rpc

import (
	"context"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *StartedService) StartNetworkQualityTest(
	req *daemon.NetworkQualityTestRequest,
	server grpc.ServerStreamingServer[daemon.NetworkQualityTestProgress],
) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}

	var obType string
	var unreachable bool
	if tag := req.GetOutboundTag(); tag != "" {
		ob, ok := s.engine.LookupOutbound(tag)
		if !ok {
			return status.Error(codes.NotFound, "outbound not found: "+tag)
		}
		obType = ob.Type
		unreachable = ob.Unreachable
	}

	profile := state.ResolveNetworkQualityProfile(req.GetOutboundTag(), obType, unreachable)

	stepDelay := 250 * time.Millisecond
	if s.engine.FastTests() {
		stepDelay = 15 * time.Millisecond
	} else if req.GetMaxRuntimeSeconds() > 0 {
		maxDur := time.Duration(req.GetMaxRuntimeSeconds()) * time.Second
		if perStep := maxDur / 10; perStep > 0 && perStep < stepDelay {
			stepDelay = perStep
		}
	}

	start := time.Now()
	sleepStep := func() error {
		timer := time.NewTimer(stepDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			return nil
		}
	}

	if profile.Error != "" {
		if err := server.Send(&daemon.NetworkQualityTestProgress{
			Phase:     0,
			ElapsedMs: time.Since(start).Milliseconds(),
		}); err != nil {
			return err
		}
		if err := sleepStep(); err != nil {
			return err
		}
		return server.Send(&daemon.NetworkQualityTestProgress{
			Phase:     3,
			ElapsedMs: time.Since(start).Milliseconds(),
			IsFinal:   true,
			Error:     profile.Error,
		})
	}

	// Phase 0: Idle latency
	if err := server.Send(&daemon.NetworkQualityTestProgress{
		Phase:         0,
		IdleLatencyMs: profile.IdleLatencyMs,
		ElapsedMs:     time.Since(start).Milliseconds(),
	}); err != nil {
		return err
	}
	if err := sleepStep(); err != nil {
		return err
	}

	// Phase 1: Download ramp-up (accuracy 0 -> 1 -> 2)
	dlSteps := []struct {
		frac float64
		acc  int32
	}{
		{0.35, 0},
		{0.72, 1},
		{1.00, 2},
	}
	for _, st := range dlSteps {
		if err := server.Send(&daemon.NetworkQualityTestProgress{
			Phase:                    1,
			IdleLatencyMs:            profile.IdleLatencyMs,
			DownloadCapacity:         int64(float64(profile.DownloadCapacity) * st.frac),
			DownloadRPM:              int32(float64(profile.DownloadRPM) * st.frac),
			DownloadCapacityAccuracy: st.acc,
			DownloadRPMAccuracy:      st.acc,
			ElapsedMs:                time.Since(start).Milliseconds(),
		}); err != nil {
			return err
		}
		if err := sleepStep(); err != nil {
			return err
		}
	}

	// Phase 2: Upload ramp-up (accuracy 0 -> 1 -> 2)
	ulSteps := []struct {
		frac float64
		acc  int32
	}{
		{0.35, 0},
		{0.75, 1},
		{1.00, 2},
	}
	for _, st := range ulSteps {
		if err := server.Send(&daemon.NetworkQualityTestProgress{
			Phase:                    2,
			IdleLatencyMs:            profile.IdleLatencyMs,
			DownloadCapacity:         profile.DownloadCapacity,
			DownloadRPM:              profile.DownloadRPM,
			DownloadCapacityAccuracy: 2,
			DownloadRPMAccuracy:      2,
			UploadCapacity:           int64(float64(profile.UploadCapacity) * st.frac),
			UploadRPM:                int32(float64(profile.UploadRPM) * st.frac),
			UploadCapacityAccuracy:   st.acc,
			UploadRPMAccuracy:        st.acc,
			ElapsedMs:                time.Since(start).Milliseconds(),
		}); err != nil {
			return err
		}
		if err := sleepStep(); err != nil {
			return err
		}
	}

	// Phase 3: Done (isFinal: true)
	return server.Send(&daemon.NetworkQualityTestProgress{
		Phase:                    3,
		IdleLatencyMs:            profile.IdleLatencyMs,
		DownloadCapacity:         profile.DownloadCapacity,
		UploadCapacity:           profile.UploadCapacity,
		DownloadRPM:              profile.DownloadRPM,
		UploadRPM:                profile.UploadRPM,
		DownloadCapacityAccuracy: 2,
		UploadCapacityAccuracy:   2,
		DownloadRPMAccuracy:      2,
		UploadRPMAccuracy:        2,
		ElapsedMs:                time.Since(start).Milliseconds(),
		IsFinal:                  true,
	})
}

func (s *StartedService) StartSTUNTest(
	req *daemon.STUNTestRequest,
	server grpc.ServerStreamingServer[daemon.STUNTestProgress],
) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}

	var obType string
	var unreachable bool
	if tag := req.GetOutboundTag(); tag != "" {
		ob, ok := s.engine.LookupOutbound(tag)
		if !ok {
			return status.Error(codes.NotFound, "outbound not found: "+tag)
		}
		obType = ob.Type
		unreachable = ob.Unreachable
	}

	profile := state.ResolveSTUNProfile(req.GetOutboundTag(), obType, unreachable)

	stepDelay := 450 * time.Millisecond
	if s.engine.FastTests() {
		stepDelay = 15 * time.Millisecond
	}
	sleepStep := func(ctx context.Context) error {
		timer := time.NewTimer(stepDelay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
			return nil
		}
	}

	if profile.Error != "" {
		if err := server.Send(&daemon.STUNTestProgress{Phase: 0}); err != nil {
			return err
		}
		if err := sleepStep(ctx); err != nil {
			return err
		}
		return server.Send(&daemon.STUNTestProgress{
			Phase:   3,
			IsFinal: true,
			Error:   profile.Error,
		})
	}

	// Phase 0: Binding
	if err := server.Send(&daemon.STUNTestProgress{
		Phase:        0,
		ExternalAddr: profile.ExternalAddr,
		LatencyMs:    profile.LatencyMs,
	}); err != nil {
		return err
	}
	if err := sleepStep(ctx); err != nil {
		return err
	}

	// Phase 1: NAT Mapping
	if err := server.Send(&daemon.STUNTestProgress{
		Phase:            1,
		ExternalAddr:     profile.ExternalAddr,
		LatencyMs:        profile.LatencyMs,
		NatMapping:       profile.NATMapping,
		NatTypeSupported: profile.NATTypeSupported,
	}); err != nil {
		return err
	}
	if err := sleepStep(ctx); err != nil {
		return err
	}

	// Phase 2: NAT Filtering
	if err := server.Send(&daemon.STUNTestProgress{
		Phase:            2,
		ExternalAddr:     profile.ExternalAddr,
		LatencyMs:        profile.LatencyMs,
		NatMapping:       profile.NATMapping,
		NatFiltering:     profile.NATFiltering,
		NatTypeSupported: profile.NATTypeSupported,
	}); err != nil {
		return err
	}
	if err := sleepStep(ctx); err != nil {
		return err
	}

	// Phase 3: Done
	return server.Send(&daemon.STUNTestProgress{
		Phase:            3,
		ExternalAddr:     profile.ExternalAddr,
		LatencyMs:        profile.LatencyMs,
		NatMapping:       profile.NATMapping,
		NatFiltering:     profile.NATFiltering,
		NatTypeSupported: profile.NATTypeSupported,
		IsFinal:          true,
	})
}
