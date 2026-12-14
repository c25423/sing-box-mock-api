package rpc

import (
	"context"
	"net"
	"strings"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/locale"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

func (s *StartedService) SubscribeTailscaleStatus(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.TailscaleStatusUpdate]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	selectedLocale := locale.FromContext(ctx)
	ch, unsub := s.engine.TailscaleBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.TailscaleBroadcaster.Seq()
		endpoints := s.engine.TailscaleSnapshot()
		protoEndpoints := make([]*daemon.TailscaleEndpointStatus, 0, len(endpoints))
		for _, ep := range endpoints {
			protoEndpoints = append(protoEndpoints, tailscaleEndpointToProto(ep, selectedLocale))
		}
		if err := server.Send(&daemon.TailscaleStatusUpdate{
			Endpoints: protoEndpoints,
		}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.TailscaleBroadcaster, ch, seq) {
			return nil
		}
	}
}

func tailscaleEndpointToProto(ep *state.TailscaleEndpointState, loc *locale.Locale) *daemon.TailscaleEndpointStatus {
	var waiting, receiving, unread int32
	if ep.Inbox != nil {
		waiting = int32(len(ep.Inbox.Files))
		receiving = int32(len(ep.Inbox.Receiving))
		unread = ep.Inbox.UnreadCount
	}
	userGroups := make([]*daemon.TailscaleUserGroup, len(ep.UserGroups))
	for i, ug := range ep.UserGroups {
		peers := make([]*daemon.TailscalePeer, len(ug.Peers))
		for j, p := range ug.Peers {
			peers[j] = tailscalePeerToProto(p)
		}
		userGroups[i] = &daemon.TailscaleUserGroup{
			UserID:        ug.UserID,
			LoginName:     ug.LoginName,
			DisplayName:   ug.DisplayName,
			ProfilePicURL: ug.ProfilePicURL,
			Peers:         peers,
		}
	}
	res := &daemon.TailscaleEndpointStatus{
		EndpointTag:        ep.EndpointTag,
		BackendState:       ep.BackendState,
		StateText:          loc.TailscaleStateText(ep.BackendState),
		AuthURL:            ep.AuthURL,
		NetworkName:        ep.NetworkName,
		MagicDNSSuffix:     ep.MagicDNSSuffix,
		UserGroups:         userGroups,
		KeyAuth:            ep.KeyAuth,
		CanShareFiles:      ep.CanShareFiles,
		WaitingFileCount:   waiting,
		ReceivingFileCount: receiving,
		UnreadFileCount:    unread,
		CertDomains:        append([]string(nil), ep.CertDomains...),
	}
	if ep.Self != nil {
		res.Self = tailscalePeerToProto(ep.Self)
	}
	if ep.ExitNode != nil {
		res.ExitNode = tailscalePeerToProto(ep.ExitNode)
	}
	return res
}

func tailscalePeerToProto(p *state.TailscalePeerState) *daemon.TailscalePeer {
	return &daemon.TailscalePeer{
		HostName:        p.HostName,
		DnsName:         p.DNSName,
		Os:              p.OS,
		TailscaleIPs:    append([]string(nil), p.TailscaleIPs...),
		Online:          p.Online,
		ExitNode:        p.ExitNode,
		ExitNodeOption:  p.ExitNodeOption,
		Active:          p.Active,
		RxBytes:         p.RxBytes,
		TxBytes:         p.TxBytes,
		KeyExpiry:       p.KeyExpiry,
		StableID:        p.StableID,
		Expired:         p.Expired,
		SshHostKeys:     append([]string(nil), p.SSHHostKeys...),
		ShareeNode:      p.ShareeNode,
		LastSeen:        p.LastSeen,
		CanReceiveFiles: p.CanReceiveFiles,
	}
}

func (s *StartedService) SetTailscaleExitNode(ctx context.Context, req *daemon.SetTailscaleExitNodeRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.SetTailscaleExitNode(req.GetEndpointTag(), req.GetStableID()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) TailscaleLogout(ctx context.Context, req *daemon.TailscaleLogoutRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.TailscaleLogout(req.GetEndpointTag()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) TailscaleReauthenticate(ctx context.Context, req *daemon.TailscaleReauthenticateRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.TailscaleReauthenticate(req.GetEndpointTag()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) StartTailscalePing(req *daemon.TailscalePingRequest, server grpc.ServerStreamingServer[daemon.TailscalePingResponse]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ep, err := s.engine.GetTailscaleEndpoint(req.GetEndpointTag())
	if err != nil {
		return err
	}
	if ep.BackendState != "Running" {
		return status.Error(codes.FailedPrecondition, "tailscale endpoint is not running")
	}
	peer := findPeerByAddress(ep, req.GetPeerIP())
	if peer == nil {
		return status.Error(codes.NotFound, "tailscale peer not found: "+req.GetPeerIP())
	}

	targetIP := req.GetPeerIP()
	if len(peer.TailscaleIPs) > 0 && net.ParseIP(targetIP) == nil {
		targetIP = peer.TailscaleIPs[0]
	}

	interval := 350 * time.Millisecond
	if s.engine.FastTests() {
		interval = 15 * time.Millisecond
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	seq := 0
	for {
		seq++
		var resp *daemon.TailscalePingResponse
		if !peer.Online {
			resp = &daemon.TailscalePingResponse{
				Error: "ping timeout",
			}
		} else if seq <= 2 {
			resp = &daemon.TailscalePingResponse{
				LatencyMs:      64.5 - float64(seq)*6.2,
				IsDirect:       false,
				DerpRegionID:   1,
				DerpRegionCode: "tok",
			}
			if peer.ShareeNode && seq == 2 {
				resp.PeerRelay = "198.51.100.12:41641"
			}
		} else {
			resp = &daemon.TailscalePingResponse{
				LatencyMs: 14.2 - float64(seq%4)*0.8,
				IsDirect:  true,
				Endpoint:  net.JoinHostPort(targetIP, "41641"),
			}
		}
		if err := server.Send(resp); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (s *StartedService) GetTailscaleCertificate(ctx context.Context, req *daemon.TailscaleCertificateRequest) (*daemon.TailscaleCertificate, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	ep, err := s.engine.GetTailscaleEndpoint(req.GetEndpointTag())
	if err != nil {
		return nil, err
	}
	if ep.BackendState != "Running" {
		return nil, status.Error(codes.FailedPrecondition, "tailscale endpoint is not running")
	}
	domain := strings.TrimSpace(req.GetDomain())
	if domain == "" {
		return nil, status.Error(codes.InvalidArgument, "domain is required")
	}
	minValid := time.Duration(req.GetMinValiditySeconds()) * time.Second
	certPEM, keyPEM, err := state.GenerateSelfSignedCert([]string{domain}, nil, minValid)
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &daemon.TailscaleCertificate{
		CertificatePEM: certPEM,
		PrivateKeyPEM:  keyPEM,
	}, nil
}

func findPeerByAddress(ep *state.TailscaleEndpointState, addr string) *state.TailscalePeerState {
	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if host == "" {
		return nil
	}
	matches := func(p *state.TailscalePeerState) bool {
		if p == nil {
			return false
		}
		if strings.ToLower(p.StableID) == host || strings.ToLower(p.HostName) == host {
			return true
		}
		if strings.TrimSuffix(strings.ToLower(p.DNSName), ".") == host {
			return true
		}
		for _, ip := range p.TailscaleIPs {
			if strings.ToLower(ip) == host {
				return true
			}
		}
		return false
	}
	for _, ug := range ep.UserGroups {
		for _, p := range ug.Peers {
			if matches(p) {
				return p
			}
		}
	}
	if matches(ep.Self) {
		return ep.Self
	}
	return nil
}
