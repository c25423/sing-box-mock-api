package tests

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNetworkQualityPhasesProfilesFastTestsAndCancel(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true})
	ctx := env.ctxWithMeta("", "")

	// Unknown outbound -> NOT_FOUND
	sErr, err := env.client.StartNetworkQualityTest(ctx, &daemon.NetworkQualityTestRequest{OutboundTag: "does-not-exist"})
	if err == nil {
		_, err = sErr.Recv()
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unknown outbound code = %v, want NotFound", status.Code(err))
	}

	// Direct outbound: strictly ordered phases 0 -> 1 -> 2 -> 3 ending in isFinal: true
	start := time.Now()
	sDirect, err := env.client.StartNetworkQualityTest(ctx, &daemon.NetworkQualityTestRequest{
		OutboundTag: "direct",
		Serial:      true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var phases []int32
	var last *daemon.NetworkQualityTestProgress
	for {
		p, err := sDirect.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("Recv: %v", err)
		}
		phases = append(phases, p.GetPhase())
		last = p
	}
	if time.Since(start) > time.Second {
		t.Fatalf("--fast-tests NetworkQuality took too long: %v", time.Since(start))
	}
	if len(phases) < 4 || phases[0] != 0 || phases[len(phases)-1] != 3 || !last.GetIsFinal() || last.GetDownloadCapacity() <= 0 || last.GetUploadCapacity() <= 0 {
		t.Fatalf("unexpected NetworkQuality results: phases=%v last=%+v", phases, last)
	}
	for i := 1; i < len(phases); i++ {
		if phases[i] < phases[i-1] {
			t.Fatalf("phase regressed: %v", phases)
		}
	}

	// Unreachable node emits final message with non-empty error and isFinal: true
	sFail, err := env.client.StartNetworkQualityTest(ctx, &daemon.NetworkQualityTestRequest{OutboundTag: "de-timeout"})
	if err != nil {
		t.Fatal(err)
	}
	var failFinal *daemon.NetworkQualityTestProgress
	for {
		p, err := sFail.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		failFinal = p
	}
	if failFinal == nil || !failFinal.GetIsFinal() || failFinal.GetError() == "" {
		t.Fatalf("expected error final message for de-timeout, got %+v", failFinal)
	}

	// Mid-stream cancellation terminates cleanly
	cCtx, cancel := context.WithCancel(ctx)
	sCancel, err := env.client.StartNetworkQualityTest(cCtx, &daemon.NetworkQualityTestRequest{OutboundTag: "jp-01"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sCancel.Recv(); err != nil {
		t.Fatal(err)
	}
	cancel()
	for {
		_, err := sCancel.Recv()
		if err != nil {
			break
		}
	}
}

func TestSTUNPhasesEnumsFastTestsAndCancel(t *testing.T) {
	env := startTestEnv(t, testEnvConfig{Static: true, FastTests: true})
	ctx := env.ctxWithMeta("", "")

	// Unknown outbound -> NOT_FOUND
	sErr, err := env.client.StartSTUNTest(ctx, &daemon.STUNTestRequest{OutboundTag: "missing"})
	if err == nil {
		_, err = sErr.Recv()
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("unknown outbound STUN code = %v, want NotFound", status.Code(err))
	}

	checkOutbound := func(tag string, wantSupported bool) {
		t.Helper()
		stream, err := env.client.StartSTUNTest(ctx, &daemon.STUNTestRequest{OutboundTag: tag})
		if err != nil {
			t.Fatal(err)
		}
		var phases []int32
		var final *daemon.STUNTestProgress
		for {
			p, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			if p.GetNatMapping() == 1 {
				t.Fatalf("natMapping must NEVER be 1 (reserved): %+v", p)
			}
			if p.GetNatMapping() < 0 || p.GetNatMapping() > 4 {
				t.Fatalf("natMapping out of range: %d", p.GetNatMapping())
			}
			if p.GetNatFiltering() < 0 || p.GetNatFiltering() > 3 {
				t.Fatalf("natFiltering out of range: %d", p.GetNatFiltering())
			}
			phases = append(phases, p.GetPhase())
			final = p
		}
		if len(phases) != 4 || phases[0] != 0 || phases[1] != 1 || phases[2] != 2 || phases[3] != 3 || !final.GetIsFinal() {
			t.Fatalf("unexpected STUN phases for %q: %v final=%+v", tag, phases, final)
		}
		if final.GetNatTypeSupported() != wantSupported {
			t.Fatalf("natTypeSupported(%s) = %v, want %v", tag, final.GetNatTypeSupported(), wantSupported)
		}
	}

	checkOutbound("direct", true)
	checkOutbound("jp-01", true)
	checkOutbound("us-01", false)
}
