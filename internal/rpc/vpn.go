package rpc

import (
	"context"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/locale"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
)

// --- OpenConnect ---

func (s *StartedService) SubscribeOpenConnectStatus(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.OpenConnectStatusUpdate]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	selectedLocale := locale.FromContext(ctx)
	ch, unsub := s.engine.OpenConnectBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.OpenConnectBroadcaster.Seq()
		eps := s.engine.OpenConnectSnapshot()
		out := make([]*daemon.OpenConnectEndpointStatus, 0, len(eps))
		for _, ep := range eps {
			out = append(out, openConnectEndpointToProto(ep, selectedLocale))
		}
		if err := server.Send(&daemon.OpenConnectStatusUpdate{Endpoints: out}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.OpenConnectBroadcaster, ch, seq) {
			return nil
		}
	}
}

func openConnectEndpointToProto(ep *state.OpenConnectEndpointState, loc *locale.Locale) *daemon.OpenConnectEndpointStatus {
	res := &daemon.OpenConnectEndpointStatus{
		EndpointTag: ep.EndpointTag,
		State:       ep.State,
		StateText:   loc.VPNStateText(ep.State),
		Error:       ep.Error,
	}
	if ep.TunnelInfo != nil {
		res.TunnelInfo = &daemon.OpenConnectTunnelInfo{
			Server:         ep.TunnelInfo.Server,
			Flavor:         ep.TunnelInfo.Flavor,
			Transport:      ep.TunnelInfo.Transport,
			Ipv4:           append([]string(nil), ep.TunnelInfo.IPv4...),
			Ipv6:           append([]string(nil), ep.TunnelInfo.IPv6...),
			Dns:            append([]string(nil), ep.TunnelInfo.DNS...),
			Mtu:            ep.TunnelInfo.MTU,
			ConnectedSince: ep.TunnelInfo.ConnectedSince,
		}
	}
	if ep.AuthChallenge != nil {
		ch := &daemon.OpenConnectAuthChallenge{
			Id:      ep.AuthChallenge.ID,
			Banner:  ep.AuthChallenge.Banner,
			Message: ep.AuthChallenge.Message,
			Error:   ep.AuthChallenge.Error,
		}
		if ep.AuthChallenge.Form != nil {
			fields := make([]*daemon.OpenConnectAuthFormField, len(ep.AuthChallenge.Form.Fields))
			for i, f := range ep.AuthChallenge.Form.Fields {
				opts := make([]*daemon.OpenConnectAuthFormChoice, len(f.Options))
				for j, o := range f.Options {
					opts[j] = &daemon.OpenConnectAuthFormChoice{
						Value: o.Value,
						Label: o.Label,
					}
				}
				fields[i] = &daemon.OpenConnectAuthFormField{
					SubmissionKey: f.SubmissionKey,
					Name:          f.Name,
					Label:         f.Label,
					Kind:          f.Kind,
					Value:         f.Value,
					Options:       opts,
				}
			}
			ch.Challenge = &daemon.OpenConnectAuthChallenge_Form{
				Form: &daemon.OpenConnectAuthForm{Fields: fields},
			}
		} else if ep.AuthChallenge.Browser != nil {
			b := ep.AuthChallenge.Browser
			ch.Challenge = &daemon.OpenConnectAuthChallenge_Browser{
				Browser: &daemon.OpenConnectBrowserRequest{
					Url:                 b.URL,
					FinalURL:            b.FinalURL,
					CookieNames:         append([]string(nil), b.CookieNames...),
					EarlyCookieNames:    append([]string(nil), b.EarlyCookieNames...),
					HeaderNames:         append([]string(nil), b.HeaderNames...),
					CallbackURLPrefixes: append([]string(nil), b.CallbackURLPrefixes...),
					CacheID:             b.CacheID,
				},
			}
		}
		res.AuthChallenge = ch
	}
	return res
}

func (s *StartedService) SubmitOpenConnectAuthResponse(ctx context.Context, req *daemon.OpenConnectAuthResponseSubmission) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.SubmitOpenConnectAuthResponse(ctx, req); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) CancelOpenConnectAuthChallenge(ctx context.Context, req *daemon.OpenConnectAuthChallengeCancel) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.CancelOpenConnectAuthChallenge(req.GetEndpointTag(), req.GetChallengeID()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// --- OpenVPN ---

func (s *StartedService) SubscribeOpenVPNStatus(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.OpenVPNStatusUpdate]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	selectedLocale := locale.FromContext(ctx)
	ch, unsub := s.engine.OpenVPNBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.OpenVPNBroadcaster.Seq()
		eps := s.engine.OpenVPNSnapshot()
		out := make([]*daemon.OpenVPNEndpointStatus, 0, len(eps))
		for _, ep := range eps {
			out = append(out, openVPNEndpointToProto(ep, selectedLocale))
		}
		if err := server.Send(&daemon.OpenVPNStatusUpdate{Endpoints: out}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.OpenVPNBroadcaster, ch, seq) {
			return nil
		}
	}
}

func openVPNEndpointToProto(ep *state.OpenVPNEndpointState, loc *locale.Locale) *daemon.OpenVPNEndpointStatus {
	res := &daemon.OpenVPNEndpointStatus{
		EndpointTag: ep.EndpointTag,
		State:       ep.State,
		StateText:   loc.VPNStateText(ep.State),
		Error:       ep.Error,
	}
	if ep.TunnelInfo != nil {
		res.TunnelInfo = &daemon.OpenVPNTunnelInfo{
			Server:         ep.TunnelInfo.Server,
			Network:        ep.TunnelInfo.Network,
			Cipher:         ep.TunnelInfo.Cipher,
			Ipv4:           append([]string(nil), ep.TunnelInfo.IPv4...),
			Ipv6:           append([]string(nil), ep.TunnelInfo.IPv6...),
			Dns:            append([]string(nil), ep.TunnelInfo.DNS...),
			Mtu:            ep.TunnelInfo.MTU,
			ConnectedSince: ep.TunnelInfo.ConnectedSince,
		}
	}
	if ep.Challenge != nil {
		res.Challenge = &daemon.OpenVPNChallenge{
			Id:            ep.Challenge.ID,
			Kind:          ep.Challenge.Kind,
			Username:      ep.Challenge.Username,
			Message:       ep.Challenge.Message,
			Url:           ep.Challenge.URL,
			SecretMessage: ep.Challenge.SecretMessage,
			Echo:          ep.Challenge.Echo,
			PreviousError: ep.Challenge.PreviousError,
			Deadline:      ep.Challenge.Deadline,
		}
	}
	return res
}

func (s *StartedService) SubmitOpenVPNChallengeResponse(ctx context.Context, req *daemon.OpenVPNChallengeSubmission) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.SubmitOpenVPNChallengeResponse(ctx, req); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) CancelOpenVPNChallenge(ctx context.Context, req *daemon.OpenVPNChallengeCancel) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.CancelOpenVPNChallenge(req.GetEndpointTag(), req.GetChallengeID()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// --- IKEv2 ---

func (s *StartedService) SubscribeIKEv2Status(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.IKEv2StatusUpdate]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	selectedLocale := locale.FromContext(ctx)
	ch, unsub := s.engine.IKEv2Broadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.IKEv2Broadcaster.Seq()
		eps := s.engine.IKEv2Snapshot()
		out := make([]*daemon.IKEv2EndpointStatus, 0, len(eps))
		for _, ep := range eps {
			out = append(out, ikev2EndpointToProto(ep, selectedLocale))
		}
		if err := server.Send(&daemon.IKEv2StatusUpdate{Endpoints: out}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.IKEv2Broadcaster, ch, seq) {
			return nil
		}
	}
}

func ikev2EndpointToProto(ep *state.IKEv2EndpointState, loc *locale.Locale) *daemon.IKEv2EndpointStatus {
	res := &daemon.IKEv2EndpointStatus{
		EndpointTag: ep.EndpointTag,
		State:       ep.State,
		StateText:   loc.VPNStateText(ep.State),
		Error:       ep.Error,
		LastError:   ep.LastError,
	}
	if ep.TunnelInfo != nil {
		res.TunnelInfo = &daemon.IKEv2TunnelInfo{
			Server:         ep.TunnelInfo.Server,
			Transport:      ep.TunnelInfo.Transport,
			LocalAddress:   ep.TunnelInfo.LocalAddress,
			RemoteAddress:  ep.TunnelInfo.RemoteAddress,
			Ipv4:           append([]string(nil), ep.TunnelInfo.IPv4...),
			Ipv6:           append([]string(nil), ep.TunnelInfo.IPv6...),
			Dns:            append([]string(nil), ep.TunnelInfo.DNS...),
			Mtu:            ep.TunnelInfo.MTU,
			ConnectedSince: ep.TunnelInfo.ConnectedSince,
		}
	}
	return res
}
