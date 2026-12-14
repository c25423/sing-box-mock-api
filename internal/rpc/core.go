package rpc

import (
	"context"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/locale"
	"github.com/c25423/sing-box-mock-api/internal/state"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const minStreamInterval = 50 * time.Millisecond

func clampInterval(ns int64) time.Duration {
	if ns <= 0 {
		return time.Second
	}
	d := time.Duration(ns)
	if d < minStreamInterval {
		return minStreamInterval
	}
	return d
}

// --- Metadata, Lifecycle & Warnings ---

func (s *StartedService) GetVersion(_ context.Context, _ *emptypb.Empty) (*daemon.Version, error) {
	version, apiVersion := s.engine.GetVersion()
	return &daemon.Version{
		Version:    version,
		ApiVersion: apiVersion,
	}, nil
}

func (s *StartedService) GetStartedAt(_ context.Context, _ *emptypb.Empty) (*daemon.StartedAt, error) {
	return &daemon.StartedAt{
		StartedAt: s.engine.GetStartedAtMs(),
	}, nil
}

func waitForSignal(ctx context.Context, b *state.SignalBroadcaster, ch <-chan struct{}, lastSeq uint64) bool {
	for b.Seq() == lastSeq {
		select {
		case <-ctx.Done():
			return false
		case <-ch:
		}
	}
	return true
}

func (s *StartedService) SubscribeServiceStatus(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.ServiceStatus]) error {
	ch, unsub := s.engine.ServiceStatusBroadcaster.Subscribe()
	defer unsub()

	ctx := server.Context()
	for {
		seq := s.engine.ServiceStatusBroadcaster.Seq()
		st := s.engine.GetServiceStatus()
		if err := server.Send(&daemon.ServiceStatus{
			Status:       st.Status,
			ErrorMessage: st.ErrorMessage,
		}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.ServiceStatusBroadcaster, ch, seq) {
			return nil
		}
	}
}

func (s *StartedService) GetDeprecatedWarnings(ctx context.Context, _ *emptypb.Empty) (*daemon.DeprecatedWarnings, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	selectedLocale := locale.FromContext(ctx)
	warnings := s.engine.GetDeprecatedWarnings()
	out := make([]*daemon.DeprecatedWarning, 0, len(warnings))
	for _, w := range warnings {
		out = append(out, &daemon.DeprecatedWarning{
			Message:           w.LocalizedMessage(selectedLocale),
			Impending:         w.Impending,
			MigrationLink:     w.MigrationLink,
			Description:       w.Description,
			DeprecatedVersion: w.DeprecatedVersion,
			ScheduledVersion:  w.ScheduledVersion,
		})
	}
	return &daemon.DeprecatedWarnings{Warnings: out}, nil
}

func (s *StartedService) SubscribeNotifications(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.NotificationEvent]) error {
	ch, unsub := s.engine.NotificationBroadcaster.Subscribe()
	defer unsub()

	ctx := server.Context()
	for _, initial := range s.engine.ActiveNotifications() {
		if err := server.Send(notificationToProto(initial)); err != nil {
			return err
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case ev := <-ch:
			if ev == nil {
				continue
			}
			if err := server.Send(notificationToProto(ev)); err != nil {
				return err
			}
		}
	}
}

func notificationToProto(ev *state.NotificationEventState) *daemon.NotificationEvent {
	if ev.Cancel {
		return &daemon.NotificationEvent{
			Event: &daemon.NotificationEvent_Cancel{
				Cancel: &daemon.NotificationCancel{
					Identifier: ev.Identifier,
					TypeID:     ev.TypeID,
				},
			},
		}
	}
	return &daemon.NotificationEvent{
		Event: &daemon.NotificationEvent_Send{
			Send: &daemon.Notification{
				Identifier: ev.Identifier,
				TypeName:   ev.TypeName,
				TypeID:     ev.TypeID,
				Title:      ev.Title,
				Subtitle:   ev.Subtitle,
				Body:       ev.Body,
				OpenURL:    ev.OpenURL,
			},
		},
	}
}

// --- Live Status & Traffic Telemetry ---

func (s *StartedService) SubscribeStatus(req *daemon.SubscribeStatusRequest, server grpc.ServerStreamingServer[daemon.Status]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	interval := clampInterval(req.GetInterval())
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	snap := s.engine.GetStatusSnapshot()
	prevUp := snap.UplinkTotal
	prevDown := snap.DownlinkTotal
	prevGen := snap.ConnGeneration
	prevAvail := snap.TrafficAvailable

	if err := server.Send(&daemon.Status{
		Memory:           snap.Memory,
		Goroutines:       snap.Goroutines,
		ConnectionsIn:    snap.ConnectionsIn,
		ConnectionsOut:   snap.ConnectionsOut,
		TrafficAvailable: snap.TrafficAvailable,
		Uplink:           0,
		Downlink:         0,
		UplinkTotal:      snap.UplinkTotal,
		DownlinkTotal:    snap.DownlinkTotal,
	}); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
		snap = s.engine.GetStatusSnapshot()
		var upRate, downRate int64
		if snap.TrafficAvailable && prevAvail && snap.ConnGeneration == prevGen {
			if snap.UplinkTotal >= prevUp {
				upRate = snap.UplinkTotal - prevUp
			}
			if snap.DownlinkTotal >= prevDown {
				downRate = snap.DownlinkTotal - prevDown
			}
		}
		prevUp = snap.UplinkTotal
		prevDown = snap.DownlinkTotal
		prevGen = snap.ConnGeneration
		prevAvail = snap.TrafficAvailable

		if err := server.Send(&daemon.Status{
			Memory:           snap.Memory,
			Goroutines:       snap.Goroutines,
			ConnectionsIn:    snap.ConnectionsIn,
			ConnectionsOut:   snap.ConnectionsOut,
			TrafficAvailable: snap.TrafficAvailable,
			Uplink:           upRate,
			Downlink:         downRate,
			UplinkTotal:      snap.UplinkTotal,
			DownlinkTotal:    snap.DownlinkTotal,
		}); err != nil {
			return err
		}
	}
}

// --- Logs ---

func (s *StartedService) SubscribeLog(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.Log]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ch, unsub := s.engine.LogBroadcaster.Subscribe()
	defer unsub()

	entries, lastSeq, lastGen := s.engine.LogSnapshot()
	if err := server.Send(&daemon.Log{
		Messages: logEntriesToProto(entries),
		Reset_:   true,
	}); err != nil {
		return err
	}

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ch:
		}
		delta, reset, newSeq, newGen := s.engine.LogsSince(lastSeq, lastGen)
		lastSeq = newSeq
		lastGen = newGen
		if !reset && len(delta) == 0 {
			continue
		}
		if err := server.Send(&daemon.Log{
			Messages: logEntriesToProto(delta),
			Reset_:   reset,
		}); err != nil {
			return err
		}
	}
}

func logEntriesToProto(entries []state.LogEntry) []*daemon.Log_Message {
	if len(entries) == 0 {
		return nil
	}
	out := make([]*daemon.Log_Message, len(entries))
	for i, e := range entries {
		out[i] = &daemon.Log_Message{
			Level:   e.Level,
			Message: e.Message,
		}
	}
	return out
}

func (s *StartedService) GetDefaultLogLevel(ctx context.Context, _ *emptypb.Empty) (*daemon.DefaultLogLevel, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	return &daemon.DefaultLogLevel{
		Level: s.engine.GetDefaultLogLevel(),
	}, nil
}

func (s *StartedService) ClearLogs(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	s.engine.ClearLogs()
	return &emptypb.Empty{}, nil
}

// --- Outbound Groups, Outbounds & URLTest ---

func (s *StartedService) SubscribeGroups(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.Groups]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ch, unsub := s.engine.GroupsBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.GroupsBroadcaster.Seq()
		if err := server.Send(&daemon.Groups{Group: s.engine.GroupsSnapshot()}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.GroupsBroadcaster, ch, seq) {
			return nil
		}
	}
}

func (s *StartedService) SubscribeOutbounds(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.OutboundList]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ch, unsub := s.engine.OutboundsBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.OutboundsBroadcaster.Seq()
		if err := server.Send(&daemon.OutboundList{Outbounds: s.engine.OutboundsSnapshot()}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.OutboundsBroadcaster, ch, seq) {
			return nil
		}
	}
}

func (s *StartedService) SelectOutbound(ctx context.Context, req *daemon.SelectOutboundRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.SelectOutbound(req.GetGroupTag(), req.GetOutboundTag()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) URLTest(ctx context.Context, req *daemon.URLTestRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.URLTest(ctx, req.GetOutboundTag()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) SetGroupExpand(ctx context.Context, req *daemon.SetGroupExpandRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.SetGroupExpand(req.GetGroupTag(), req.GetIsExpand()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// --- Clash Mode ---

func (s *StartedService) GetClashModeStatus(ctx context.Context, _ *emptypb.Empty) (*daemon.ClashModeStatus, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	modes, current := s.engine.GetClashModeStatus()
	return &daemon.ClashModeStatus{
		ModeList:    modes,
		CurrentMode: current,
	}, nil
}

func (s *StartedService) SubscribeClashMode(_ *emptypb.Empty, server grpc.ServerStreamingServer[daemon.ClashMode]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	ch, unsub := s.engine.ClashModeBroadcaster.Subscribe()
	defer unsub()

	for {
		seq := s.engine.ClashModeBroadcaster.Seq()
		_, current := s.engine.GetClashModeStatus()
		if err := server.Send(&daemon.ClashMode{Mode: current}); err != nil {
			return err
		}
		if !waitForSignal(ctx, s.engine.ClashModeBroadcaster, ch, seq) {
			return nil
		}
	}
}

func (s *StartedService) SetClashMode(ctx context.Context, req *daemon.ClashMode) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.SetClashMode(req.GetMode()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// --- Connections ---

type connTrackerSnapshot struct {
	uplink     int64
	downlink   int64
	hadTraffic bool
}

func (s *StartedService) SubscribeConnections(req *daemon.SubscribeConnectionsRequest, server grpc.ServerStreamingServer[daemon.ConnectionEvents]) error {
	ctx := server.Context()
	if err := s.requireStarted(ctx); err != nil {
		return err
	}
	if !s.engine.ConnectionTrackingAvailable() {
		return status.Error(codes.Unimplemented, "connection tracking not available")
	}

	evCh, unsub := s.engine.ConnectionBroadcaster.Subscribe()
	defer unsub()

	snapshots := make(map[string]connTrackerSnapshot)
	active, closed, curGen := s.engine.ConnectionsSnapshot()
	initialEvents := buildInitialConnectionEvents(active, closed, snapshots)
	if err := server.Send(&daemon.ConnectionEvents{
		Events: initialEvents,
		Reset_: true,
	}); err != nil {
		return err
	}

	interval := clampInterval(req.GetInterval())
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil

		case ev := <-evCh:
			if !s.engine.ConnectionTrackingAvailable() {
				return status.Error(codes.Unimplemented, "connection tracking not available")
			}
			var batch []state.ConnectionDomainEvent
			batch = append(batch, ev)
		drainLoop:
			for {
				select {
				case nextEv := <-evCh:
					batch = append(batch, nextEv)
				default:
					break drainLoop
				}
			}

			hasReset := false
			for _, b := range batch {
				if b.Reset {
					hasReset = true
					break
				}
			}
			if hasReset {
				clear(snapshots)
				active, closed, curGen = s.engine.ConnectionsSnapshot()
				resetEvents := buildInitialConnectionEvents(active, closed, snapshots)
				if err := server.Send(&daemon.ConnectionEvents{
					Events: resetEvents,
					Reset_: true,
				}); err != nil {
					return err
				}
				continue
			}

			var outEvents []*daemon.ConnectionEvent
			for _, b := range batch {
				switch b.Type {
				case daemon.ConnectionEventType_CONNECTION_EVENT_NEW:
					if b.Connection == nil {
						continue
					}
					if _, exists := snapshots[b.ID]; exists {
						continue
					}
					snapshots[b.ID] = connTrackerSnapshot{
						uplink:   b.Connection.UplinkTotal,
						downlink: b.Connection.DownlinkTotal,
					}
					outEvents = append(outEvents, &daemon.ConnectionEvent{
						Type:       daemon.ConnectionEventType_CONNECTION_EVENT_NEW,
						Id:         b.ID,
						Connection: connectionToProto(b.Connection),
					})
				case daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED:
					delete(snapshots, b.ID)
					var protoConn *daemon.Connection
					if b.Connection != nil {
						protoConn = connectionToProto(b.Connection)
					}
					outEvents = append(outEvents, &daemon.ConnectionEvent{
						Type:       daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED,
						Id:         b.ID,
						ClosedAt:   b.ClosedAtMs,
						Connection: protoConn,
					})
				}
			}
			if len(outEvents) > 0 {
				if err := server.Send(&daemon.ConnectionEvents{Events: outEvents}); err != nil {
					return err
				}
			}

		case <-ticker.C:
			if !s.engine.ConnectionTrackingAvailable() {
				return status.Error(codes.Unimplemented, "connection tracking not available")
			}
			active, closed, newGen := s.engine.ConnectionsSnapshot()
			if newGen != curGen {
				clear(snapshots)
				curGen = newGen
				resetEvents := buildInitialConnectionEvents(active, closed, snapshots)
				if err := server.Send(&daemon.ConnectionEvents{
					Events: resetEvents,
					Reset_: true,
				}); err != nil {
					return err
				}
				continue
			}

			events := buildDeltaConnectionEvents(active, closed, snapshots)
			if len(events) == 0 {
				continue
			}
			if err := server.Send(&daemon.ConnectionEvents{Events: events}); err != nil {
				return err
			}
		}
	}
}

func buildInitialConnectionEvents(active, closed []*state.ConnectionState, snapshots map[string]connTrackerSnapshot) []*daemon.ConnectionEvent {
	events := make([]*daemon.ConnectionEvent, 0, len(active)+len(closed))
	for _, c := range active {
		events = append(events, &daemon.ConnectionEvent{
			Type:       daemon.ConnectionEventType_CONNECTION_EVENT_NEW,
			Id:         c.ID,
			Connection: connectionToProto(c),
		})
		snapshots[c.ID] = connTrackerSnapshot{
			uplink:   c.UplinkTotal,
			downlink: c.DownlinkTotal,
		}
	}
	for _, c := range closed {
		events = append(events, &daemon.ConnectionEvent{
			Type:       daemon.ConnectionEventType_CONNECTION_EVENT_NEW,
			Id:         c.ID,
			Connection: connectionToProto(c),
		})
	}
	return events
}

func buildDeltaConnectionEvents(active, closed []*state.ConnectionState, snapshots map[string]connTrackerSnapshot) []*daemon.ConnectionEvent {
	var events []*daemon.ConnectionEvent
	activeSet := make(map[string]struct{}, len(active))

	for _, c := range active {
		activeSet[c.ID] = struct{}{}
		snap, exists := snapshots[c.ID]
		if !exists {
			snapshots[c.ID] = connTrackerSnapshot{
				uplink:   c.UplinkTotal,
				downlink: c.DownlinkTotal,
			}
			events = append(events, &daemon.ConnectionEvent{
				Type:       daemon.ConnectionEventType_CONNECTION_EVENT_NEW,
				Id:         c.ID,
				Connection: connectionToProto(c),
			})
			continue
		}
		dUp := c.UplinkTotal - snap.uplink
		dDown := c.DownlinkTotal - snap.downlink
		if dUp > 0 || dDown > 0 {
			snap.uplink = c.UplinkTotal
			snap.downlink = c.DownlinkTotal
			snap.hadTraffic = true
			snapshots[c.ID] = snap
			events = append(events, &daemon.ConnectionEvent{
				Type:          daemon.ConnectionEventType_CONNECTION_EVENT_UPDATE,
				Id:            c.ID,
				UplinkDelta:   dUp,
				DownlinkDelta: dDown,
			})
			continue
		}
		if snap.hadTraffic {
			snap.uplink = c.UplinkTotal
			snap.downlink = c.DownlinkTotal
			snap.hadTraffic = false
			snapshots[c.ID] = snap
			events = append(events, &daemon.ConnectionEvent{
				Type:          daemon.ConnectionEventType_CONNECTION_EVENT_UPDATE,
				Id:            c.ID,
				UplinkDelta:   0,
				DownlinkDelta: 0,
			})
		}
	}

	closedMap := make(map[string]*state.ConnectionState, len(closed))
	for _, c := range closed {
		closedMap[c.ID] = c
	}
	for id := range snapshots {
		if _, ok := activeSet[id]; ok {
			continue
		}
		closedAtMs := time.Now().UnixMilli()
		var protoConn *daemon.Connection
		if c, ok := closedMap[id]; ok {
			if c.ClosedAtMs > 0 {
				closedAtMs = c.ClosedAtMs
			}
			protoConn = connectionToProto(c)
		}
		events = append(events, &daemon.ConnectionEvent{
			Type:       daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED,
			Id:         id,
			ClosedAt:   closedAtMs,
			Connection: protoConn,
		})
		delete(snapshots, id)
	}
	return events
}

func connectionToProto(c *state.ConnectionState) *daemon.Connection {
	var pi *daemon.ProcessInfo
	if c.ProcessInfo != nil {
		pi = &daemon.ProcessInfo{
			ProcessId:    c.ProcessInfo.ProcessID,
			UserId:       c.ProcessInfo.UserID,
			UserName:     c.ProcessInfo.UserName,
			ProcessPath:  c.ProcessInfo.ProcessPath,
			PackageNames: append([]string(nil), c.ProcessInfo.PackageNames...),
		}
	}
	return &daemon.Connection{
		Id:            c.ID,
		Inbound:       c.Inbound,
		InboundType:   c.InboundType,
		IpVersion:     c.IPVersion,
		Network:       c.Network,
		Source:        c.Source,
		Destination:   c.Destination,
		Domain:        c.Domain,
		Protocol:      c.Protocol,
		User:          c.User,
		FromOutbound:  c.FromOutbound,
		CreatedAt:     c.CreatedAtMs,
		ClosedAt:      c.ClosedAtMs,
		UplinkTotal:   c.UplinkTotal,
		DownlinkTotal: c.DownlinkTotal,
		Rule:          c.Rule,
		Outbound:      c.Outbound,
		OutboundType:  c.OutboundType,
		ChainList:     append([]string(nil), c.ChainList...),
		ProcessInfo:   pi,
	}
}

func (s *StartedService) CloseConnection(ctx context.Context, req *daemon.CloseConnectionRequest) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	if err := s.engine.CloseConnection(req.GetId()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *StartedService) CloseAllConnections(ctx context.Context, _ *emptypb.Empty) (*emptypb.Empty, error) {
	if err := s.requireStarted(ctx); err != nil {
		return nil, err
	}
	s.engine.CloseAllConnections()
	return &emptypb.Empty{}, nil
}
