package state

import (
	"context"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// EngineOptions configures the initial state of StateEngine.
type EngineOptions struct {
	VersionString string
	APIVersion    int32
	Secret        string
	Scenario      string
	Fixture       *Fixture
	Seed          int64
	Static        bool
	FastTests     bool
}

// ResetOptions configures an atomic state reset via POST /_mock/reset.
type ResetOptions struct {
	Scenario *string  `json:"scenario,omitempty"`
	Seed     *int64   `json:"seed,omitempty"`
	Static   *bool    `json:"static,omitempty"`
	Fixture  *Fixture `json:"fixture,omitempty"`
}

// ConfigPatch updates runtime server settings dynamically via POST /_mock/config.
type ConfigPatch struct {
	Secret                      *string `json:"secret,omitempty"`
	TrafficAvailable            *bool   `json:"trafficAvailable,omitempty"`
	ConnectionTrackingAvailable *bool   `json:"connectionTrackingAvailable,omitempty"`
	FastTests                   *bool   `json:"fastTests,omitempty"`
	TaildropDownloadDelayMs     *int    `json:"taildropDownloadDelayMs,omitempty"`
}

// StateSummary is returned by GET /_mock/state.
type StateSummary struct {
	Version                     string `json:"version"`
	APIVersion                  int32  `json:"apiVersion"`
	Scenario                    string `json:"scenario"`
	Seed                        int64  `json:"seed"`
	Static                      bool   `json:"static"`
	Paused                      bool   `json:"paused"`
	FastTests                   bool   `json:"fastTests"`
	SecretConfigured            bool   `json:"secretConfigured"`
	TrafficAvailable            bool   `json:"trafficAvailable"`
	ConnectionTrackingAvailable bool   `json:"connectionTrackingAvailable"`
	ServiceStatus               string `json:"serviceStatus"`
	ClashMode                   string `json:"clashMode"`
	Groups                      int    `json:"groups"`
	Outbounds                   int    `json:"outbounds"`
	ActiveConnections           int    `json:"activeConnections"`
	ClosedConnections           int    `json:"closedConnections"`
	LogEntries                  int    `json:"logEntries"`
	DeprecatedWarnings          int    `json:"deprecatedWarnings"`
	TailscaleEndpoints          int    `json:"tailscaleEndpoints"`
	OpenConnectEndpoints        int    `json:"openConnectEndpoints"`
	OpenVPNEndpoints            int    `json:"openVPNEndpoints"`
	IKEv2Endpoints              int    `json:"ikev2Endpoints"`
	USBIPServers                int    `json:"usbipServers"`
	UplinkTotal                 int64  `json:"uplinkTotal"`
	DownlinkTotal               int64  `json:"downlinkTotal"`
}

// StateEngine holds the authoritative in-memory state of the mock sing-box instance.
type StateEngine struct {
	mu sync.RWMutex

	versionString string
	apiVersion    int32
	secret        string
	scenario      string
	seed          int64
	staticMode    bool
	paused        bool
	fastTests     bool

	trafficAvailable            bool
	connectionTrackingAvailable bool
	taildropDownloadDelayMs     int

	rng     *rand.Rand
	nextSeq uint64

	serviceStatus       ServiceStatusState
	startedAtMs         int64
	defaultLogLevel     daemon.LogLevel
	clashModes          []string
	currentClashMode    string
	outbounds           []*OutboundState
	outboundByTag       map[string]*OutboundState
	groups              []*GroupState
	groupByTag          map[string]*GroupState
	activeConns         []*ConnectionState
	closedConns         []*ConnectionState
	totalUplink         int64
	totalDownlink       int64
	connGeneration      uint64
	logGeneration       uint64
	logBuf              *LogBuffer
	warnings            []*DeprecatedWarningState
	activeNotifications []*NotificationEventState
	tailscale           []*TailscaleEndpointState
	openConnect         []*OpenConnectEndpointState
	openVPN             []*OpenVPNEndpointState
	ikev2               []*IKEv2EndpointState
	usbipServers        []*USBIPServerState
	memoryBytes         uint64
	goroutines          int32
	tickCount           uint64

	// Broadcasters
	ServiceStatusBroadcaster *SignalBroadcaster
	GroupsBroadcaster        *SignalBroadcaster
	OutboundsBroadcaster     *SignalBroadcaster
	ClashModeBroadcaster     *SignalBroadcaster
	TailscaleBroadcaster     *SignalBroadcaster
	TaildropBroadcaster      *SignalBroadcaster
	USBIPBroadcaster         *SignalBroadcaster
	OpenConnectBroadcaster   *SignalBroadcaster
	OpenVPNBroadcaster       *SignalBroadcaster
	IKEv2Broadcaster         *SignalBroadcaster
	LogBroadcaster           *SignalBroadcaster
	NotificationBroadcaster  *EventBroadcaster[*NotificationEventState]
	ConnectionBroadcaster    *EventBroadcaster[ConnectionDomainEvent]

	usbStreamID atomic.Uint64
	usbDeviceID atomic.Uint64

	stopOnce sync.Once
	stopCh   chan struct{}
	wg       sync.WaitGroup
}

// NewStateEngine builds and initializes a StateEngine from EngineOptions.
func NewStateEngine(opts EngineOptions) (*StateEngine, error) {
	if opts.VersionString == "" {
		opts.VersionString = "1.15.0-mock"
	}
	if opts.APIVersion == 0 {
		opts.APIVersion = 5
	}
	if opts.Scenario == "" {
		opts.Scenario = "full"
	}
	if opts.Seed == 0 {
		opts.Seed = 1
	}

	e := &StateEngine{
		versionString:               opts.VersionString,
		apiVersion:                  opts.APIVersion,
		secret:                      opts.Secret,
		scenario:                    opts.Scenario,
		seed:                        opts.Seed,
		staticMode:                  opts.Static,
		paused:                      opts.Static,
		fastTests:                   opts.FastTests,
		trafficAvailable:            true,
		connectionTrackingAvailable: true,
		logBuf:                      NewLogBuffer(DefaultLogCapacity),
		ServiceStatusBroadcaster:    NewSignalBroadcaster(),
		GroupsBroadcaster:           NewSignalBroadcaster(),
		OutboundsBroadcaster:        NewSignalBroadcaster(),
		ClashModeBroadcaster:        NewSignalBroadcaster(),
		TailscaleBroadcaster:        NewSignalBroadcaster(),
		TaildropBroadcaster:         NewSignalBroadcaster(),
		USBIPBroadcaster:            NewSignalBroadcaster(),
		OpenConnectBroadcaster:      NewSignalBroadcaster(),
		OpenVPNBroadcaster:          NewSignalBroadcaster(),
		IKEv2Broadcaster:            NewSignalBroadcaster(),
		LogBroadcaster:              NewSignalBroadcaster(),
		NotificationBroadcaster:     NewEventBroadcaster[*NotificationEventState](64),
		ConnectionBroadcaster:       NewEventBroadcaster[ConnectionDomainEvent](128),
		stopCh:                      make(chan struct{}),
	}

	if err := e.loadLocked(opts.Scenario, opts.Fixture, opts.Seed, opts.Static); err != nil {
		return nil, err
	}
	return e, nil
}

// Start launches the background live simulation loop.
func (e *StateEngine) Start() {
	e.wg.Add(1)
	go func() {
		defer e.wg.Done()
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-e.stopCh:
				return
			case <-ticker.C:
				e.mu.Lock()
				shouldTick := !e.paused && e.serviceStatus.Status == daemon.ServiceStatus_STARTED
				if shouldTick {
					e.stepLocked(1)
				}
				e.mu.Unlock()
			}
		}
	}()
}

// Close stops background simulation loops cleanly.
func (e *StateEngine) Close() {
	e.stopOnce.Do(func() {
		close(e.stopCh)
	})
	e.wg.Wait()
}

func (e *StateEngine) loadLocked(scenario string, fixture *Fixture, seed int64, staticMode bool) error {
	now := time.Now()
	data, err := BuildScenario(scenario, seed, staticMode, now)
	if err != nil {
		return err
	}
	baseSec := now.Unix()
	if staticMode {
		baseSec = fixedStaticEpoch.Unix()
	}
	if fixture != nil {
		data, err = ApplyFixture(data, fixture, baseSec)
		if err != nil {
			return err
		}
	}

	e.scenario = scenario
	e.seed = seed
	e.staticMode = staticMode
	e.paused = staticMode
	e.rng = rand.New(rand.NewSource(seed + 10007))
	e.nextSeq = 1
	e.tickCount = 0

	e.serviceStatus = data.ServiceStatus
	e.startedAtMs = data.StartedAtMs
	e.defaultLogLevel = data.DefaultLogLevel
	e.clashModes = append([]string(nil), data.ClashModes...)
	e.currentClashMode = data.CurrentClashMode
	e.outbounds = data.Outbounds
	e.outboundByTag = make(map[string]*OutboundState, len(data.Outbounds))
	for _, ob := range e.outbounds {
		e.outboundByTag[ob.Tag] = ob
	}
	e.groups = data.Groups
	e.groupByTag = make(map[string]*GroupState, len(data.Groups))
	for _, g := range e.groups {
		e.groupByTag[g.Tag] = g
	}
	e.activeConns = data.Connections
	e.closedConns = data.ClosedConnections
	e.recomputeInitialTotalsLocked()
	e.connGeneration++
	e.logGeneration++

	e.logBuf = NewLogBuffer(DefaultLogCapacity)
	e.logBuf.generation = e.logGeneration
	for _, l := range data.Logs {
		e.logBuf.Append(l.Level, l.Message)
	}
	e.warnings = data.Warnings
	e.activeNotifications = data.ActiveNotifications
	e.tailscale = data.Tailscale
	e.openConnect = data.OpenConnect
	e.openVPN = data.OpenVPN
	e.ikev2 = data.IKEv2
	e.usbipServers = data.USBIPServers
	e.memoryBytes = data.MemoryBytes
	e.goroutines = data.Goroutines
	return nil
}

func (e *StateEngine) recomputeInitialTotalsLocked() {
	var up, down int64
	for _, c := range e.activeConns {
		up += c.UplinkTotal
		down += c.DownlinkTotal
	}
	for _, c := range e.closedConns {
		up += c.UplinkTotal
		down += c.DownlinkTotal
	}
	e.totalUplink = up
	e.totalDownlink = down
}

// Reset atomically replaces all domain state and broadcasts fresh snapshots without dropping streams.
func (e *StateEngine) Reset(opts ResetOptions) error {
	e.mu.Lock()
	scenario := e.scenario
	if opts.Scenario != nil {
		scenario = *opts.Scenario
	}
	seed := e.seed
	if opts.Seed != nil {
		seed = *opts.Seed
	}
	staticMode := e.staticMode
	if opts.Static != nil {
		staticMode = *opts.Static
	}
	if opts.Fixture != nil {
		if err := opts.Fixture.Validate(); err != nil {
			e.mu.Unlock()
			return status.Error(codes.InvalidArgument, err.Error())
		}
	}
	if err := e.loadLocked(scenario, opts.Fixture, seed, staticMode); err != nil {
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, err.Error())
	}
	activeCopy := e.cloneConnectionsLocked(e.activeConns)
	closedCopy := e.cloneConnectionsLocked(e.closedConns)
	notifs := append([]*NotificationEventState(nil), e.activeNotifications...)
	e.mu.Unlock()

	e.ServiceStatusBroadcaster.Notify()
	e.GroupsBroadcaster.Notify()
	e.OutboundsBroadcaster.Notify()
	e.ClashModeBroadcaster.Notify()
	e.TailscaleBroadcaster.Notify()
	e.TaildropBroadcaster.Notify()
	e.USBIPBroadcaster.Notify()
	e.OpenConnectBroadcaster.Notify()
	e.OpenVPNBroadcaster.Notify()
	e.IKEv2Broadcaster.Notify()
	e.LogBroadcaster.Notify()

	// Emit reset frame to SubscribeConnections subscribers
	allConns := append(activeCopy, closedCopy...)
	e.ConnectionBroadcaster.Emit(ConnectionDomainEvent{
		Reset: true,
	})
	for _, c := range allConns {
		_ = c // Initial snapshot rebuilt inside ConnectionBroadcaster reset handling
	}
	for _, n := range notifs {
		e.NotificationBroadcaster.Emit(n)
	}
	return nil
}

// Summary returns a JSON-ready overview of current state and config.
func (e *StateEngine) Summary() StateSummary {
	e.mu.RLock()
	defer e.mu.RUnlock()

	logEntries, _, _ := e.logBuf.Snapshot()
	return StateSummary{
		Version:                     e.versionString,
		APIVersion:                  e.apiVersion,
		Scenario:                    e.scenario,
		Seed:                        e.seed,
		Static:                      e.staticMode,
		Paused:                      e.paused,
		FastTests:                   e.fastTests,
		SecretConfigured:            e.secret != "",
		TrafficAvailable:            e.trafficAvailable,
		ConnectionTrackingAvailable: e.connectionTrackingAvailable,
		ServiceStatus:               e.serviceStatus.Status.String(),
		ClashMode:                   e.currentClashMode,
		Groups:                      len(e.groups),
		Outbounds:                   len(e.outbounds),
		ActiveConnections:           len(e.activeConns),
		ClosedConnections:           len(e.closedConns),
		LogEntries:                  len(logEntries),
		DeprecatedWarnings:          len(e.warnings),
		TailscaleEndpoints:          len(e.tailscale),
		OpenConnectEndpoints:        len(e.openConnect),
		OpenVPNEndpoints:            len(e.openVPN),
		IKEv2Endpoints:              len(e.ikev2),
		USBIPServers:                len(e.usbipServers),
		UplinkTotal:                 e.totalUplink,
		DownlinkTotal:               e.totalDownlink,
	}
}

// UpdateConfig dynamically updates runtime options.
func (e *StateEngine) UpdateConfig(patch ConfigPatch) error {
	e.mu.Lock()
	if patch.Secret != nil {
		e.secret = *patch.Secret
	}
	if patch.TrafficAvailable != nil {
		e.trafficAvailable = *patch.TrafficAvailable
	}
	if patch.ConnectionTrackingAvailable != nil {
		e.connectionTrackingAvailable = *patch.ConnectionTrackingAvailable
	}
	if patch.FastTests != nil {
		e.fastTests = *patch.FastTests
	}
	if patch.TaildropDownloadDelayMs != nil {
		if *patch.TaildropDownloadDelayMs < 0 {
			e.mu.Unlock()
			return status.Error(codes.InvalidArgument, "taildropDownloadDelayMs must be >= 0")
		}
		e.taildropDownloadDelayMs = *patch.TaildropDownloadDelayMs
	}
	e.mu.Unlock()
	return nil
}

// Secret returns the currently configured Bearer secret (empty if disabled).
func (e *StateEngine) Secret() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.secret
}

// FastTests returns true when --fast-tests is active.
func (e *StateEngine) FastTests() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.fastTests
}

// StaticMode returns true when --static is active.
func (e *StateEngine) StaticMode() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.staticMode
}

// TaildropDownloadDelay returns the configured per-chunk download delay.
func (e *StateEngine) TaildropDownloadDelay() time.Duration {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return time.Duration(e.taildropDownloadDelayMs) * time.Millisecond
}

// GetVersion returns version metadata.
func (e *StateEngine) GetVersion() (string, int32) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.versionString, e.apiVersion
}

// GetStartedAtMs returns Unix milliseconds of service start.
func (e *StateEngine) GetStartedAtMs() int64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.startedAtMs
}

// GetServiceStatus returns the current lifecycle status.
func (e *StateEngine) GetServiceStatus() ServiceStatusState {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.serviceStatus
}

// SetServiceStatus transitions ServiceStatus and notifies subscribers.
func (e *StateEngine) SetServiceStatus(st daemon.ServiceStatus_Type, errMsg string) {
	e.mu.Lock()
	prev := e.serviceStatus.Status
	e.serviceStatus = ServiceStatusState{
		Status:       st,
		ErrorMessage: errMsg,
	}
	if st == daemon.ServiceStatus_STARTED && prev != daemon.ServiceStatus_STARTED {
		if e.staticMode {
			e.startedAtMs = fixedStaticEpoch.UnixMilli()
		} else {
			e.startedAtMs = time.Now().UnixMilli()
		}
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("service status transitioned to %s", st.String()))
	e.mu.Unlock()
	e.ServiceStatusBroadcaster.Notify()
}

// PauseSimulation pauses background simulation ticks.
func (e *StateEngine) PauseSimulation() {
	e.mu.Lock()
	e.paused = true
	e.mu.Unlock()
}

// ResumeSimulation enables background simulation ticks.
func (e *StateEngine) ResumeSimulation() {
	e.mu.Lock()
	e.paused = false
	e.mu.Unlock()
}

// StepSimulation advances deterministic simulation by N ticks.
func (e *StateEngine) StepSimulation(ticks int) error {
	if ticks <= 0 {
		return status.Error(codes.InvalidArgument, "ticks must be > 0")
	}
	e.mu.Lock()
	e.stepLocked(ticks)
	e.mu.Unlock()
	return nil
}

func (e *StateEngine) stepLocked(ticks int) {
	for i := 0; i < ticks; i++ {
		e.tickCount++
		nowMs := e.nowLocked().UnixMilli()

		// 1. Increment active connections' traffic deterministically
		for _, c := range e.activeConns {
			dUp := int64(512 + e.rng.Intn(24*1024))
			dDown := int64(2048 + e.rng.Intn(180*1024))
			c.UplinkTotal += dUp
			c.DownlinkTotal += dDown
			e.totalUplink += dUp
			e.totalDownlink += dDown
		}

		// 2. Periodically close oldest connection and open a new coherent one
		if e.tickCount%3 == 0 && len(e.activeConns) > 0 {
			oldest := e.activeConns[0]
			e.activeConns = e.activeConns[1:]
			oldest.ClosedAtMs = nowMs
			e.closedConns = append(e.closedConns, oldest)
			if len(e.closedConns) > DefaultClosedConnectionsMax {
				e.closedConns = e.closedConns[len(e.closedConns)-DefaultClosedConnectionsMax:]
			}
			closedCopy := cloneConnection(oldest)
			e.ConnectionBroadcaster.Emit(ConnectionDomainEvent{
				Type:       daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED,
				ID:         oldest.ID,
				Connection: closedCopy,
				ClosedAtMs: nowMs,
			})
		}

		if len(e.outbounds) > 0 && (len(e.activeConns) < 4 || e.tickCount%2 == 0) {
			newConn := e.generateConnectionLocked(nowMs)
			e.activeConns = append(e.activeConns, newConn)
			e.totalUplink += newConn.UplinkTotal
			e.totalDownlink += newConn.DownlinkTotal
			e.ConnectionBroadcaster.Emit(ConnectionDomainEvent{
				Type:       daemon.ConnectionEventType_CONNECTION_EVENT_NEW,
				ID:         newConn.ID,
				Connection: cloneConnection(newConn),
			})
		}

		// 3. Fluctuate memory and goroutines
		deltaMem := int64(e.rng.Intn(2*1024*1024)) - 1024*1024
		nextMem := int64(e.memoryBytes) + deltaMem
		if nextMem < 24*1024*1024 {
			nextMem = 24 * 1024 * 1024
		}
		if nextMem > 128*1024*1024 {
			nextMem = 128 * 1024 * 1024
		}
		e.memoryBytes = uint64(nextMem)
		e.goroutines = int32(48 + e.rng.Intn(42))

		// 4. Advance online Tailscale peer byte counters & incoming Taildrop transfers
		tsChanged := false
		tdChanged := false
		for _, ep := range e.tailscale {
			if ep.BackendState == "Running" {
				for _, ug := range ep.UserGroups {
					for _, p := range ug.Peers {
						if p.Online {
							p.RxBytes += int64(1024 + e.rng.Intn(16384))
							p.TxBytes += int64(512 + e.rng.Intn(8192))
							tsChanged = true
						}
					}
				}
			}
			if ep.Inbox != nil && len(ep.Inbox.Receiving) > 0 {
				var remaining []*TaildropReceivingState
				for _, rec := range ep.Inbox.Receiving {
					chunk := max(rec.Size/3, 4096)
					rec.ReceivedBytes += chunk
					if rec.ReceivedBytes >= rec.Size {
						content := make([]byte, rec.Size)
						for b := range content {
							content[b] = byte('a' + (b % 26))
						}
						ep.Inbox.Files = append(ep.Inbox.Files, &TaildropFileState{
							Name:       rec.Name,
							Size:       rec.Size,
							SenderName: rec.SenderName,
							ModifiedAt: e.nowLocked().Unix(),
							Content:    content,
						})
						ep.Inbox.UnreadCount++
						e.NotificationBroadcaster.Emit(&NotificationEventState{
							Identifier: fmt.Sprintf("taildrop/%s/%s", ep.EndpointTag, rec.Name),
							TypeName:   "Taildrop Notifications",
							TypeID:     11,
							Title:      "Taildrop File Received",
							Subtitle:   rec.SenderName,
							Body:       fmt.Sprintf("%s received from %s", rec.Name, rec.SenderName),
						})
					} else {
						remaining = append(remaining, rec)
					}
					tdChanged = true
					tsChanged = true
				}
				ep.Inbox.Receiving = remaining
			}
		}
		if tsChanged {
			e.TailscaleBroadcaster.Notify()
		}
		if tdChanged {
			e.TaildropBroadcaster.Notify()
		}

		// 5. Periodic realistic log entry
		if e.tickCount%2 == 0 {
			levels := []daemon.LogLevel{daemon.LogLevel_INFO, daemon.LogLevel_DEBUG, daemon.LogLevel_INFO, daemon.LogLevel_WARN}
			lvl := levels[e.rng.Intn(len(levels))]
			domains := []string{"api.github.com", "registry.npmjs.org", "proxy.golang.org", "cdn.cloudflare.net"}
			dom := domains[e.rng.Intn(len(domains))]
			e.appendLogLocked(lvl, fmt.Sprintf("connection: %s routed via %s mode", dom, e.currentClashMode))
		}
	}
}

func (e *StateEngine) nowLocked() time.Time {
	if e.staticMode {
		return fixedStaticEpoch.Add(time.Duration(e.tickCount) * time.Second)
	}
	return time.Now()
}

func (e *StateEngine) nextIDLocked(prefix string) string {
	seq := e.nextSeq
	e.nextSeq++
	return fmt.Sprintf("%s-%d", prefix, seq)
}

func (e *StateEngine) generateConnectionLocked(nowMs int64) *ConnectionState {
	seq := e.nextSeq
	e.nextSeq++
	id := fmt.Sprintf("22222222-2222-4222-8222-%012d", seq)

	domains := []string{"api.github.com", "cdn.jsdelivr.net", "example.com", "dns.google", "registry.npmjs.org", "tailscale.com"}
	dom := domains[e.rng.Intn(len(domains))]
	netProto := "tcp"
	proto := "tls"
	dstPort := 443
	if e.rng.Intn(4) == 0 {
		netProto = "udp"
		proto = "quic"
	}

	// Route based on current ClashMode + selected group outbounds
	outbound, outboundType, chain, rule := e.resolveRouteForModeLocked(dom)

	return &ConnectionState{
		ID:            id,
		Inbound:       "tun-in",
		InboundType:   "tun",
		IPVersion:     4,
		Network:       netProto,
		Source:        fmt.Sprintf("172.19.0.1:%d", 40000+e.rng.Intn(20000)),
		Destination:   fmt.Sprintf("198.51.100.%d:%d", 10+e.rng.Intn(200), dstPort),
		Domain:        dom,
		Protocol:      proto,
		CreatedAtMs:   nowMs,
		UplinkTotal:   int64(256 + e.rng.Intn(2048)),
		DownlinkTotal: int64(1024 + e.rng.Intn(16384)),
		Rule:          rule,
		Outbound:      outbound,
		OutboundType:  outboundType,
		ChainList:     chain,
		ProcessInfo: &ProcessInfoState{
			ProcessID:   uint32(1000 + e.rng.Intn(8000)),
			UserID:      501,
			UserName:    "alice",
			ProcessPath: "/usr/bin/curl",
		},
	}
}

func (e *StateEngine) resolveRouteForModeLocked(domain string) (outbound, outboundType string, chain []string, rule string) {
	if strings.EqualFold(e.currentClashMode, "Direct") {
		if ob, ok := e.outboundByTag["direct"]; ok {
			return ob.Tag, ob.Type, []string{ob.Tag}, "clash_mode=Direct => route(direct)"
		}
		return "direct", "direct", []string{"direct"}, "clash_mode=Direct => route(direct)"
	}

	if strings.EqualFold(e.currentClashMode, "Rule") && (strings.HasSuffix(domain, "example.com") || strings.HasSuffix(domain, "google")) {
		if ob, ok := e.outboundByTag["direct"]; ok {
			return ob.Tag, ob.Type, []string{ob.Tag}, fmt.Sprintf("domain=%s => route(direct)", domain)
		}
	}

	// Follow primary group chain (leaf-first, outer-group-last)
	if len(e.groups) > 0 {
		root := e.groups[0]
		chain = append(chain, root.Tag)
		curTag := root.Selected
		for depth := 0; depth < 8 && curTag != ""; depth++ {
			chain = append(chain, curTag)
			if g, isGroup := e.groupByTag[curTag]; isGroup {
				curTag = g.Selected
				continue
			}
			break
		}
		// Reverse chain so leaf is first and outer group is last
		for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
			chain[i], chain[j] = chain[j], chain[i]
		}
		leafTag := chain[0]
		leafType := "direct"
		if ob, ok := e.outboundByTag[leafTag]; ok {
			leafType = ob.Type
		}
		ruleStr := fmt.Sprintf("domain=%s => route(%s)", domain, root.Tag)
		if strings.EqualFold(e.currentClashMode, "Global") {
			ruleStr = fmt.Sprintf("clash_mode=Global => route(%s)", root.Tag)
		}
		return leafTag, leafType, chain, ruleStr
	}

	if len(e.outbounds) > 0 {
		ob := e.outbounds[0]
		return ob.Tag, ob.Type, []string{ob.Tag}, "final"
	}
	return "direct", "direct", []string{"direct"}, "final"
}

func (e *StateEngine) appendLogLocked(level daemon.LogLevel, message string) {
	e.logBuf.Append(level, message)
	e.LogBroadcaster.Notify()
}

// AppendLog adds a custom log entry and notifies SubscribeLog subscribers.
func (e *StateEngine) AppendLog(level daemon.LogLevel, message string) {
	e.mu.Lock()
	e.appendLogLocked(level, message)
	e.mu.Unlock()
}

// GetDefaultLogLevel returns the current default log level.
func (e *StateEngine) GetDefaultLogLevel() daemon.LogLevel {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.defaultLogLevel
}

// ClearLogs clears the ring buffer and emits reset: true to SubscribeLog subscribers.
func (e *StateEngine) ClearLogs() {
	e.mu.Lock()
	e.logGeneration++
	e.logBuf.Clear()
	e.logBuf.generation = e.logGeneration
	e.mu.Unlock()
	e.LogBroadcaster.Notify()
}

// LogSnapshot returns current log buffer entries, seq, and generation.
func (e *StateEngine) LogSnapshot() ([]LogEntry, uint64, uint64) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.logBuf.Snapshot()
}

// LogsSince returns delta entries or a reset snapshot since lastSeq/lastGen.
func (e *StateEngine) LogsSince(lastSeq uint64, lastGen uint64) ([]LogEntry, bool, uint64, uint64) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.logBuf.Since(lastSeq, lastGen)
}

// GetDeprecatedWarnings returns a copy of seeded warnings (non-destructive).
func (e *StateEngine) GetDeprecatedWarnings() []*DeprecatedWarningState {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*DeprecatedWarningState, len(e.warnings))
	for i, w := range e.warnings {
		cp := *w
		out[i] = &cp
	}
	return out
}

// ActiveNotifications returns any currently active scenario notifications.
func (e *StateEngine) ActiveNotifications() []*NotificationEventState {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*NotificationEventState, len(e.activeNotifications))
	for i, n := range e.activeNotifications {
		cp := *n
		out[i] = &cp
	}
	return out
}

// EmitNotification injects a notification send or cancel event.
func (e *StateEngine) EmitNotification(ev *NotificationEventState) {
	e.mu.Lock()
	if !ev.Cancel {
		e.upsertActiveNotificationLocked(ev)
	} else {
		var filtered []*NotificationEventState
		for _, cur := range e.activeNotifications {
			if cur.Identifier == ev.Identifier && cur.TypeID == ev.TypeID {
				continue
			}
			filtered = append(filtered, cur)
		}
		e.activeNotifications = filtered
	}
	e.mu.Unlock()
	e.NotificationBroadcaster.Emit(ev)
}

func (e *StateEngine) upsertActiveNotificationLocked(ev *NotificationEventState) {
	for i, cur := range e.activeNotifications {
		if cur.Identifier == ev.Identifier && cur.TypeID == ev.TypeID {
			e.activeNotifications[i] = ev
			return
		}
	}
	e.activeNotifications = append(e.activeNotifications, ev)
}

// StatusSnapshot holds consistent telemetry gauges and cumulative totals.
type StatusSnapshot struct {
	Memory           uint64
	Goroutines       int32
	ConnectionsIn    int32
	ConnectionsOut   int32
	TrafficAvailable bool
	UplinkTotal      int64
	DownlinkTotal    int64
	ConnGeneration   uint64
}

// GetStatusSnapshot returns coherent live gauges and totals.
func (e *StateEngine) GetStatusSnapshot() StatusSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()

	conns := int32(len(e.activeConns))
	snap := StatusSnapshot{
		Memory:           e.memoryBytes,
		Goroutines:       e.goroutines,
		ConnectionsIn:    conns,
		ConnectionsOut:   conns,
		TrafficAvailable: e.trafficAvailable,
		ConnGeneration:   e.connGeneration,
	}
	if e.trafficAvailable {
		snap.UplinkTotal = e.totalUplink
		snap.DownlinkTotal = e.totalDownlink
	}
	return snap
}

// GroupsSnapshot returns a deep copy of groups and their items' outbound metadata.
func (e *StateEngine) GroupsSnapshot() []*daemon.Group {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*daemon.Group, 0, len(e.groups))
	for _, g := range e.groups {
		items := make([]*daemon.GroupItem, 0, len(g.Items))
		for _, tag := range g.Items {
			ob, ok := e.outboundByTag[tag]
			if !ok {
				continue
			}
			items = append(items, &daemon.GroupItem{
				Tag:          ob.Tag,
				Type:         ob.Type,
				UrlTestTime:  ob.URLTestTime,
				UrlTestDelay: ob.URLTestDelay,
			})
		}
		out = append(out, &daemon.Group{
			Tag:        g.Tag,
			Type:       g.Type,
			Selectable: g.Selectable,
			Selected:   g.Selected,
			IsExpand:   g.IsExpand,
			Items:      items,
		})
	}
	return out
}

// OutboundsSnapshot returns all outbounds and endpoints as GroupItem slices.
func (e *StateEngine) OutboundsSnapshot() []*daemon.GroupItem {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*daemon.GroupItem, 0, len(e.outbounds))
	for _, ob := range e.outbounds {
		out = append(out, &daemon.GroupItem{
			Tag:          ob.Tag,
			Type:         ob.Type,
			UrlTestTime:  ob.URLTestTime,
			UrlTestDelay: ob.URLTestDelay,
		})
	}
	return out
}

// LookupOutbound returns the outbound metadata if tag exists.
func (e *StateEngine) LookupOutbound(tag string) (OutboundState, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	ob, ok := e.outboundByTag[tag]
	if !ok {
		return OutboundState{}, false
	}
	return *ob, true
}

// SelectOutbound selects outboundTag within selectable groupTag and broadcasts Groups.
func (e *StateEngine) SelectOutbound(groupTag, outboundTag string) error {
	e.mu.Lock()
	g, ok := e.groupByTag[groupTag]
	if !ok {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "selector not found: "+groupTag)
	}
	if !g.Selectable {
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, "outbound group is not selectable: "+groupTag)
	}
	found := false
	for _, item := range g.Items {
		if item == outboundTag {
			found = true
			break
		}
	}
	if !found {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "outbound not found in selector: "+outboundTag)
	}
	g.Selected = outboundTag
	if gOb, ok := e.outboundByTag[g.Tag]; ok {
		if selOb, ok2 := e.outboundByTag[outboundTag]; ok2 {
			gOb.URLTestTime = selOb.URLTestTime
			gOb.URLTestDelay = selOb.URLTestDelay
		}
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("outbound/selector[%s]: selected %s", groupTag, outboundTag))
	e.mu.Unlock()
	e.GroupsBroadcaster.Notify()
	e.OutboundsBroadcaster.Notify()
	return nil
}

// SetGroupExpand persists isExpand on groupTag and broadcasts Groups.
func (e *StateEngine) SetGroupExpand(groupTag string, isExpand bool) error {
	e.mu.Lock()
	g, ok := e.groupByTag[groupTag]
	if !ok {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "group not found: "+groupTag)
	}
	g.IsExpand = isExpand
	e.mu.Unlock()
	e.GroupsBroadcaster.Notify()
	return nil
}

// URLTest measures one outbound or group, updates delays/timestamps in both Groups and Outbounds,
// re-selects the fastest healthy node in affected urltest groups, and broadcasts updates.
func (e *StateEngine) URLTest(ctx context.Context, outboundTag string) error {
	e.mu.RLock()
	_, ok := e.outboundByTag[outboundTag]
	fast := e.fastTests
	isStatic := e.staticMode
	e.mu.RUnlock()
	if !ok {
		return status.Error(codes.NotFound, "outbound not found: "+outboundTag)
	}

	if !isStatic {
		delay := 50 * time.Millisecond
		if fast {
			delay = 5 * time.Millisecond
		}
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-timer.C:
		}
	}

	e.mu.Lock()
	nowSec := e.nowLocked().Unix()

	targets := make(map[string]bool)
	var collectTargets func(tag string, depth int)
	collectTargets = func(tag string, depth int) {
		if depth > 8 {
			return
		}
		if g, isGrp := e.groupByTag[tag]; isGrp {
			for _, item := range g.Items {
				collectTargets(item, depth+1)
			}
			return
		}
		targets[tag] = true
	}
	collectTargets(outboundTag, 0)

	for tag := range targets {
		ob, exists := e.outboundByTag[tag]
		if !exists {
			continue
		}
		ob.URLTestTime = nowSec
		if ob.Unreachable || ob.Type == "block" {
			ob.URLTestDelay = 0
			continue
		}
		if ob.Type == "direct" {
			ob.URLTestDelay = int32(10 + e.rng.Intn(8))
			continue
		}
		// Give realistic spread with some deterministic variation so urltest can pick fastest
		baseDelay := ob.URLTestDelay
		if baseDelay <= 0 {
			baseDelay = int32(40 + e.rng.Intn(220))
		} else {
			jitter := int32(e.rng.Intn(31)) - 15
			baseDelay += jitter
			if baseDelay < 15 {
				baseDelay = 15
			}
		}
		ob.URLTestDelay = baseDelay
	}

	// Re-select fastest healthy node for urltest groups containing any tested outbound,
	// and sync group OutboundState delays.
	for _, g := range e.groups {
		if g.Type == "urltest" {
			bestTag := ""
			var bestDelay int32
			for _, itemTag := range g.Items {
				itemOb, exists := e.outboundByTag[itemTag]
				if !exists || itemOb.URLTestDelay <= 0 {
					continue
				}
				if bestTag == "" || itemOb.URLTestDelay < bestDelay {
					bestTag = itemTag
					bestDelay = itemOb.URLTestDelay
				}
			}
			if bestTag != "" {
				g.Selected = bestTag
			}
		}
		if gOb, exists := e.outboundByTag[g.Tag]; exists {
			if selOb, selExists := e.outboundByTag[g.Selected]; selExists {
				gOb.URLTestTime = selOb.URLTestTime
				gOb.URLTestDelay = selOb.URLTestDelay
			}
		}
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("urltest: tested %s", outboundTag))
	e.mu.Unlock()

	e.GroupsBroadcaster.Notify()
	e.OutboundsBroadcaster.Notify()
	return nil
}

// GetClashModeStatus returns available Clash modes and current mode.
func (e *StateEngine) GetClashModeStatus() ([]string, string) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	modes := append([]string(nil), e.clashModes...)
	return modes, e.currentClashMode
}

// SetClashMode validates mode against modeList (case-insensitive) and broadcasts immediately.
func (e *StateEngine) SetClashMode(mode string) error {
	e.mu.Lock()
	matched := ""
	for _, m := range e.clashModes {
		if strings.EqualFold(m, strings.TrimSpace(mode)) {
			matched = m
			break
		}
	}
	if matched == "" {
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, fmt.Sprintf("unknown clash mode: %q", mode))
	}
	e.currentClashMode = matched
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("clash mode set to %s", matched))
	e.mu.Unlock()
	e.ClashModeBroadcaster.Notify()
	return nil
}

// ConnectionTrackingAvailable returns whether connection tracking is enabled.
func (e *StateEngine) ConnectionTrackingAvailable() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.connectionTrackingAvailable
}

// ConnectionsSnapshot returns copies of active and closed connections plus current generation.
func (e *StateEngine) ConnectionsSnapshot() (active []*ConnectionState, closed []*ConnectionState, gen uint64) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.cloneConnectionsLocked(e.activeConns), e.cloneConnectionsLocked(e.closedConns), e.connGeneration
}

func (e *StateEngine) cloneConnectionsLocked(in []*ConnectionState) []*ConnectionState {
	out := make([]*ConnectionState, len(in))
	for i, c := range in {
		out[i] = cloneConnection(c)
	}
	return out
}

func cloneConnection(c *ConnectionState) *ConnectionState {
	if c == nil {
		return nil
	}
	cp := *c
	cp.ChainList = append([]string(nil), c.ChainList...)
	if c.ProcessInfo != nil {
		pi := *c.ProcessInfo
		pi.PackageNames = append([]string(nil), c.ProcessInfo.PackageNames...)
		cp.ProcessInfo = &pi
	}
	return &cp
}

// CloseConnection marks a matching connection closed, emits CLOSED event, and returns NOT_FOUND if absent.
func (e *StateEngine) CloseConnection(id string) error {
	e.mu.Lock()
	if !e.connectionTrackingAvailable {
		e.mu.Unlock()
		return status.Error(codes.Unimplemented, "connection tracking not available")
	}
	nowMs := e.nowLocked().UnixMilli()
	idx := -1
	for i, c := range e.activeConns {
		if c.ID == id {
			idx = i
			break
		}
	}
	if idx == -1 {
		for _, c := range e.closedConns {
			if c.ID == id {
				e.mu.Unlock()
				return nil
			}
		}
		e.mu.Unlock()
		return status.Error(codes.NotFound, "connection not found: "+id)
	}
	conn := e.activeConns[idx]
	e.activeConns = append(e.activeConns[:idx], e.activeConns[idx+1:]...)
	conn.ClosedAtMs = nowMs
	e.closedConns = append(e.closedConns, conn)
	if len(e.closedConns) > DefaultClosedConnectionsMax {
		e.closedConns = e.closedConns[len(e.closedConns)-DefaultClosedConnectionsMax:]
	}
	closedCopy := cloneConnection(conn)
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("connection %s closed", id))
	e.mu.Unlock()

	e.ConnectionBroadcaster.Emit(ConnectionDomainEvent{
		Type:       daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED,
		ID:         id,
		Connection: closedCopy,
		ClosedAtMs: nowMs,
	})
	return nil
}

// CloseAllConnections closes every active connection and emits CLOSED events.
func (e *StateEngine) CloseAllConnections() {
	e.mu.Lock()
	nowMs := e.nowLocked().UnixMilli()
	toClose := e.activeConns
	e.activeConns = nil
	var events []ConnectionDomainEvent
	for _, c := range toClose {
		c.ClosedAtMs = nowMs
		e.closedConns = append(e.closedConns, c)
		events = append(events, ConnectionDomainEvent{
			Type:       daemon.ConnectionEventType_CONNECTION_EVENT_CLOSED,
			ID:         c.ID,
			Connection: cloneConnection(c),
			ClosedAtMs: nowMs,
		})
	}
	if len(e.closedConns) > DefaultClosedConnectionsMax {
		e.closedConns = e.closedConns[len(e.closedConns)-DefaultClosedConnectionsMax:]
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("closed all active connections (%d)", len(toClose)))
	e.mu.Unlock()

	for _, ev := range events {
		e.ConnectionBroadcaster.Emit(ev)
	}
}

// ConnectionActionRequest represents a control API mutation on connections.
type ConnectionActionRequest struct {
	Action        string   `json:"action"` // "open" | "update" | "close"
	ID            string   `json:"id,omitempty"`
	Domain        string   `json:"domain,omitempty"`
	Network       string   `json:"network,omitempty"`
	Outbound      string   `json:"outbound,omitempty"`
	UplinkDelta   int64    `json:"uplinkDelta,omitempty"`
	DownlinkDelta int64    `json:"downlinkDelta,omitempty"`
	ChainList     []string `json:"chainList,omitempty"`
}

// MutateConnection handles POST /_mock/events/connection.
func (e *StateEngine) MutateConnection(req ConnectionActionRequest) (string, error) {
	switch strings.ToLower(strings.TrimSpace(req.Action)) {
	case "open":
		e.mu.Lock()
		nowMs := e.nowLocked().UnixMilli()
		c := e.generateConnectionLocked(nowMs)
		if req.ID != "" {
			c.ID = req.ID
		}
		if req.Domain != "" {
			c.Domain = req.Domain
		}
		if req.Network != "" {
			c.Network = req.Network
		}
		if req.Outbound != "" {
			c.Outbound = req.Outbound
			if ob, ok := e.outboundByTag[req.Outbound]; ok {
				c.OutboundType = ob.Type
			}
			c.ChainList = []string{req.Outbound}
		}
		if len(req.ChainList) > 0 {
			c.ChainList = append([]string(nil), req.ChainList...)
		}
		e.activeConns = append(e.activeConns, c)
		e.totalUplink += c.UplinkTotal
		e.totalDownlink += c.DownlinkTotal
		cp := cloneConnection(c)
		e.mu.Unlock()
		e.ConnectionBroadcaster.Emit(ConnectionDomainEvent{
			Type:       daemon.ConnectionEventType_CONNECTION_EVENT_NEW,
			ID:         cp.ID,
			Connection: cp,
		})
		return cp.ID, nil

	case "update":
		if req.ID == "" {
			return "", status.Error(codes.InvalidArgument, "id is required for update")
		}
		if req.UplinkDelta < 0 || req.DownlinkDelta < 0 {
			return "", status.Error(codes.InvalidArgument, "uplinkDelta and downlinkDelta must be >= 0")
		}
		e.mu.Lock()
		var target *ConnectionState
		for _, c := range e.activeConns {
			if c.ID == req.ID {
				target = c
				break
			}
		}
		if target == nil {
			e.mu.Unlock()
			return "", status.Error(codes.NotFound, "active connection not found: "+req.ID)
		}
		target.UplinkTotal += req.UplinkDelta
		target.DownlinkTotal += req.DownlinkDelta
		e.totalUplink += req.UplinkDelta
		e.totalDownlink += req.DownlinkDelta
		e.mu.Unlock()
		return req.ID, nil

	case "close":
		if req.ID == "" {
			return "", status.Error(codes.InvalidArgument, "id is required for close")
		}
		if err := e.CloseConnection(req.ID); err != nil {
			return "", err
		}
		return req.ID, nil

	default:
		return "", status.Error(codes.InvalidArgument, "action must be open, update, or close")
	}
}

// TailscaleSnapshot returns deep clones of all Tailscale endpoints.
func (e *StateEngine) TailscaleSnapshot() []*TailscaleEndpointState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*TailscaleEndpointState, len(e.tailscale))
	for i, ep := range e.tailscale {
		out[i] = cloneTailscaleEndpoint(ep)
	}
	return out
}

// GetTailscaleEndpoint returns a deep clone of one Tailscale endpoint.
func (e *StateEngine) GetTailscaleEndpoint(tag string) (*TailscaleEndpointState, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		if tag == "" && len(e.tailscale) == 0 {
			return nil, status.Error(codes.NotFound, "no tailscale endpoint found")
		}
		return nil, status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	return cloneTailscaleEndpoint(ep), nil
}

func (e *StateEngine) findTailscaleLocked(tag string) *TailscaleEndpointState {
	if tag == "" {
		if len(e.tailscale) > 0 {
			return e.tailscale[0]
		}
		return nil
	}
	for _, ep := range e.tailscale {
		if ep.EndpointTag == tag {
			return ep
		}
	}
	return nil
}

func cloneTailscaleEndpoint(ep *TailscaleEndpointState) *TailscaleEndpointState {
	cp := *ep
	cp.CertDomains = append([]string(nil), ep.CertDomains...)
	if ep.Self != nil {
		cp.Self = cloneTailscalePeer(ep.Self)
	}
	if ep.ExitNode != nil {
		cp.ExitNode = cloneTailscalePeer(ep.ExitNode)
	}
	cp.UserGroups = make([]*TailscaleUserGroupState, len(ep.UserGroups))
	for i, ug := range ep.UserGroups {
		g := *ug
		g.Peers = make([]*TailscalePeerState, len(ug.Peers))
		for j, p := range ug.Peers {
			g.Peers[j] = cloneTailscalePeer(p)
		}
		cp.UserGroups[i] = &g
	}
	if ep.Inbox != nil {
		in := &TaildropInboxState{
			UnreadCount: ep.Inbox.UnreadCount,
			Files:       make([]*TaildropFileState, len(ep.Inbox.Files)),
			Receiving:   make([]*TaildropReceivingState, len(ep.Inbox.Receiving)),
		}
		for i, f := range ep.Inbox.Files {
			fc := *f
			fc.Content = append([]byte(nil), f.Content...)
			in.Files[i] = &fc
		}
		for i, r := range ep.Inbox.Receiving {
			rc := *r
			in.Receiving[i] = &rc
		}
		cp.Inbox = in
	}
	return &cp
}

func cloneTailscalePeer(p *TailscalePeerState) *TailscalePeerState {
	cp := *p
	cp.TailscaleIPs = append([]string(nil), p.TailscaleIPs...)
	cp.SSHHostKeys = append([]string(nil), p.SSHHostKeys...)
	return &cp
}

// SetTailscaleExitNode sets or clears the active exit node on a Running Tailscale endpoint.
func (e *StateEngine) SetTailscaleExitNode(tag, stableID string) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.BackendState != "Running" {
		e.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "tailscale endpoint is not running")
	}
	if stableID == "" {
		ep.ExitNode = nil
		for _, ug := range ep.UserGroups {
			for _, p := range ug.Peers {
				p.ExitNode = false
			}
		}
		e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/tailscale[%s]: cleared exit node", ep.EndpointTag))
		e.mu.Unlock()
		e.TailscaleBroadcaster.Notify()
		return nil
	}

	var matched *TailscalePeerState
	for _, ug := range ep.UserGroups {
		for _, p := range ug.Peers {
			if p.StableID == stableID {
				matched = p
				break
			}
		}
		if matched != nil {
			break
		}
	}
	if matched == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale peer not found: "+stableID)
	}
	if !matched.ExitNodeOption {
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, "peer is not an exit node option: "+stableID)
	}
	for _, ug := range ep.UserGroups {
		for _, p := range ug.Peers {
			p.ExitNode = (p.StableID == stableID)
		}
	}
	ep.ExitNode = cloneTailscalePeer(matched)
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/tailscale[%s]: set exit node to %s", ep.EndpointTag, matched.HostName))
	e.mu.Unlock()
	e.TailscaleBroadcaster.Notify()
	return nil
}

// TailscaleLogout logs out an endpoint, clears peers/exitNode, generates authURL, and emits notification typeID 10.
func (e *StateEngine) TailscaleLogout(tag string) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	authURL := fmt.Sprintf("https://login.tailscale.com/a/mock-%s-%d", ep.EndpointTag, e.nextSeq)
	e.nextSeq++
	ep.BackendState = "NeedsLogin"
	ep.AuthURL = authURL
	ep.ExitNode = nil
	ep.UserGroups = nil
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/tailscale[%s]: logged out, waiting for login", ep.EndpointTag))
	notif := &NotificationEventState{
		Identifier: "tailscale-authentication",
		TypeName:   "Tailscale Authentication Notifications",
		TypeID:     10,
		Title:      "Tailscale Authentication Required",
		Subtitle:   ep.EndpointTag,
		Body:       "Authenticate endpoint " + ep.EndpointTag,
		OpenURL:    authURL,
	}
	e.upsertActiveNotificationLocked(notif)
	e.mu.Unlock()

	e.TailscaleBroadcaster.Notify()
	e.NotificationBroadcaster.Emit(notif)
	return nil
}

// TailscaleReauthenticate initiates interactive Tailscale re-authentication without clearing peers/network metadata.
func (e *StateEngine) TailscaleReauthenticate(tag string) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.KeyAuth {
		e.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "tailscale endpoint uses auth key: "+tag)
	}
	authURL := fmt.Sprintf("https://login.tailscale.com/a/mock-reauth-%s-%d", ep.EndpointTag, e.nextSeq)
	e.nextSeq++
	ep.AuthURL = authURL
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/tailscale[%s]: reauthentication initiated", ep.EndpointTag))
	notif := &NotificationEventState{
		Identifier: "tailscale-authentication",
		TypeName:   "Tailscale Authentication Notifications",
		TypeID:     10,
		Title:      "Tailscale Authentication Required",
		Subtitle:   ep.EndpointTag,
		Body:       "Open the login URL to reauthenticate endpoint " + ep.EndpointTag,
		OpenURL:    authURL,
	}
	e.upsertActiveNotificationLocked(notif)
	e.mu.Unlock()

	e.TailscaleBroadcaster.Notify()
	e.NotificationBroadcaster.Emit(notif)
	return nil
}

// TailscaleStateUpdateRequest controls POST /_mock/events/tailscale/{tag}/state.
type TailscaleStateUpdateRequest struct {
	BackendState string  `json:"backendState,omitempty"`
	AuthURL      *string `json:"authURL,omitempty"`
	PeerStableID string  `json:"peerStableID,omitempty"`
	PeerOnline   *bool   `json:"peerOnline,omitempty"`
}

// UpdateTailscaleState transitions a Tailscale endpoint's backendState or peer online state.
func (e *StateEngine) UpdateTailscaleState(tag string, req TailscaleStateUpdateRequest) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if req.BackendState != "" {
		if !IsValidTailscaleState(req.BackendState) {
			e.mu.Unlock()
			return status.Error(codes.InvalidArgument, "invalid tailscale backendState: "+req.BackendState)
		}
		ep.BackendState = req.BackendState
		if req.BackendState == "Running" {
			ep.AuthURL = ""
			if ep.NetworkName == "" {
				ep.NetworkName = "example.com"
			}
			if ep.MagicDNSSuffix == "" {
				ep.MagicDNSSuffix = "tail12345.ts.net"
			}
			if ep.Self == nil || len(ep.UserGroups) == 0 {
				template := buildPrimaryTailscaleEndpoint(e.seed, e.nowLocked().Unix(), false)
				if ep.Self == nil {
					ep.Self = template.Self
					ep.Self.HostName = ep.EndpointTag
					ep.Self.DNSName = ep.EndpointTag + "." + ep.MagicDNSSuffix + "."
				}
				if len(ep.UserGroups) == 0 {
					ep.UserGroups = template.UserGroups
					ep.ExitNode = template.ExitNode
					if len(ep.CertDomains) == 0 {
						ep.CertDomains = []string{strings.TrimSuffix(ep.Self.DNSName, ".")}
					}
					ep.CanShareFiles = true
				}
			}
		} else if req.BackendState == "NeedsLogin" && req.AuthURL == nil && ep.AuthURL == "" {
			ep.AuthURL = fmt.Sprintf("https://login.tailscale.com/a/mock-%s-%d", ep.EndpointTag, e.nextSeq)
			e.nextSeq++
		}
	}
	if req.AuthURL != nil {
		ep.AuthURL = *req.AuthURL
	}
	if req.PeerStableID != "" && req.PeerOnline != nil {
		foundPeer := false
		for _, ug := range ep.UserGroups {
			for _, p := range ug.Peers {
				if p.StableID == req.PeerStableID {
					p.Online = *req.PeerOnline
					if !p.Online {
						p.LastSeen = e.nowLocked().Unix()
						if ep.ExitNode != nil && ep.ExitNode.StableID == p.StableID {
							ep.ExitNode.Online = false
						}
					}
					foundPeer = true
				}
			}
		}
		if !foundPeer {
			e.mu.Unlock()
			return status.Error(codes.NotFound, "tailscale peer not found: "+req.PeerStableID)
		}
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/tailscale[%s]: state updated (%s)", ep.EndpointTag, ep.BackendState))
	e.mu.Unlock()
	e.TailscaleBroadcaster.Notify()
	return nil
}

// TaildropInboxSnapshot returns a deep copy of an endpoint's Taildrop inbox.
func (e *StateEngine) TaildropInboxSnapshot(tag string) (string, *TaildropInboxState, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		if tag == "" && len(e.tailscale) == 0 {
			return "", nil, status.Error(codes.NotFound, "no Tailscale endpoint found")
		}
		return "", nil, status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	in := &TaildropInboxState{}
	if ep.Inbox != nil {
		in.UnreadCount = ep.Inbox.UnreadCount
		for _, f := range ep.Inbox.Files {
			fc := *f
			fc.Content = append([]byte(nil), f.Content...)
			in.Files = append(in.Files, &fc)
		}
		for _, r := range ep.Inbox.Receiving {
			rc := *r
			in.Receiving = append(in.Receiving, &rc)
		}
	}
	return ep.EndpointTag, in, nil
}

// MarkTaildropInboxRead resets unreadFileCount to 0 and updates SubscribeTailscaleStatus.
func (e *StateEngine) MarkTaildropInboxRead(tag string) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.Inbox != nil {
		ep.Inbox.UnreadCount = 0
	}
	e.mu.Unlock()
	e.TailscaleBroadcaster.Notify()
	return nil
}

// GetTaildropFile returns a copy of the named file's bytes and size.
func (e *StateEngine) GetTaildropFile(tag, name string) ([]byte, int64, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()

	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		return nil, 0, status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.Inbox != nil {
		for _, f := range ep.Inbox.Files {
			if f.Name == name {
				data := append([]byte(nil), f.Content...)
				return data, int64(len(data)), nil
			}
		}
	}
	return nil, 0, status.Error(codes.NotFound, "taildrop file not found: "+name)
}

// DeleteTaildropFile removes the named file and updates both TaildropInbox and TailscaleStatus.
func (e *StateEngine) DeleteTaildropFile(tag, name string) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.Inbox == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "taildrop file not found: "+name)
	}
	idx := -1
	for i, f := range ep.Inbox.Files {
		if f.Name == name {
			idx = i
			break
		}
	}
	if idx == -1 {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "taildrop file not found: "+name)
	}
	ep.Inbox.Files = append(ep.Inbox.Files[:idx], ep.Inbox.Files[idx+1:]...)
	if ep.Inbox.UnreadCount > int32(len(ep.Inbox.Files)) {
		ep.Inbox.UnreadCount = int32(len(ep.Inbox.Files))
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("taildrop[%s]: deleted %s", ep.EndpointTag, name))
	e.mu.Unlock()
	e.TaildropBroadcaster.Notify()
	e.TailscaleBroadcaster.Notify()
	return nil
}

// StartIncomingTaildrop starts a simulated incoming Taildrop transfer on endpoint tag.
func (e *StateEngine) StartIncomingTaildrop(tag, name, senderID, senderName string, size int64) error {
	if strings.TrimSpace(name) == "" {
		return status.Error(codes.InvalidArgument, "file name is required")
	}
	if size <= 0 {
		size = 64 * 1024
	}
	if senderID == "" {
		senderID = "peer-macbook-pro"
	}
	if senderName == "" {
		senderName = "macbook-pro"
	}

	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.Inbox == nil {
		ep.Inbox = &TaildropInboxState{}
	}
	ep.Inbox.Receiving = append(ep.Inbox.Receiving, &TaildropReceivingState{
		Name:          name,
		Size:          size,
		ReceivedBytes: 0,
		SenderID:      senderID,
		SenderName:    senderName,
	})
	ep.CanShareFiles = true
	notif := &NotificationEventState{
		Identifier: fmt.Sprintf("taildrop/%s/%s", ep.EndpointTag, name),
		TypeName:   "Taildrop Notifications",
		TypeID:     11,
		Title:      "Receiving Taildrop File",
		Subtitle:   senderName,
		Body:       fmt.Sprintf("Receiving %s from %s", name, senderName),
	}
	e.upsertActiveNotificationLocked(notif)
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("taildrop[%s]: receiving %s from %s (%d bytes)", ep.EndpointTag, name, senderName, size))
	e.mu.Unlock()

	e.TaildropBroadcaster.Notify()
	e.TailscaleBroadcaster.Notify()
	e.NotificationBroadcaster.Emit(notif)
	return nil
}

// CancelTaildropReceiving cancels an in-progress incoming Taildrop file transfer.
func (e *StateEngine) CancelTaildropReceiving(tag, senderID, name string) error {
	e.mu.Lock()
	ep := e.findTailscaleLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "tailscale endpoint not found: "+tag)
	}
	if ep.Inbox == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "receiving transfer not found")
	}
	idx := -1
	for i, r := range ep.Inbox.Receiving {
		if r.Name == name && (senderID == "" || r.SenderID == senderID) {
			idx = i
			break
		}
	}
	if idx == -1 {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "receiving transfer not found")
	}
	ep.Inbox.Receiving = append(ep.Inbox.Receiving[:idx], ep.Inbox.Receiving[idx+1:]...)
	notif := &NotificationEventState{
		Cancel:     true,
		Identifier: fmt.Sprintf("taildrop/%s/%s", ep.EndpointTag, name),
		TypeID:     11,
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("taildrop[%s]: canceled receiving %s", ep.EndpointTag, name))
	e.mu.Unlock()

	e.NotificationBroadcaster.Emit(notif)
	e.TaildropBroadcaster.Notify()
	e.TailscaleBroadcaster.Notify()
	return nil
}

// OpenConnectSnapshot returns deep copies of all OpenConnect endpoints.
func (e *StateEngine) OpenConnectSnapshot() []*OpenConnectEndpointState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*OpenConnectEndpointState, len(e.openConnect))
	for i, ep := range e.openConnect {
		out[i] = cloneOpenConnectEndpoint(ep)
	}
	return out
}

func cloneOpenConnectEndpoint(ep *OpenConnectEndpointState) *OpenConnectEndpointState {
	cp := *ep
	if ep.TunnelInfo != nil {
		ti := *ep.TunnelInfo
		ti.IPv4 = append([]string(nil), ep.TunnelInfo.IPv4...)
		ti.IPv6 = append([]string(nil), ep.TunnelInfo.IPv6...)
		ti.DNS = append([]string(nil), ep.TunnelInfo.DNS...)
		cp.TunnelInfo = &ti
	}
	if ep.AuthChallenge != nil {
		ch := *ep.AuthChallenge
		if ep.AuthChallenge.Form != nil {
			f := &OpenConnectFormState{}
			for _, fld := range ep.AuthChallenge.Form.Fields {
				nf := *fld
				nf.Options = append([]OpenConnectFormChoiceState(nil), fld.Options...)
				f.Fields = append(f.Fields, &nf)
			}
			ch.Form = f
		}
		if ep.AuthChallenge.Browser != nil {
			b := *ep.AuthChallenge.Browser
			b.CookieNames = append([]string(nil), ep.AuthChallenge.Browser.CookieNames...)
			b.EarlyCookieNames = append([]string(nil), ep.AuthChallenge.Browser.EarlyCookieNames...)
			b.HeaderNames = append([]string(nil), ep.AuthChallenge.Browser.HeaderNames...)
			b.CallbackURLPrefixes = append([]string(nil), ep.AuthChallenge.Browser.CallbackURLPrefixes...)
			ch.Browser = &b
		}
		cp.AuthChallenge = &ch
	}
	return &cp
}

func (e *StateEngine) findOpenConnectLocked(tag string) *OpenConnectEndpointState {
	for _, ep := range e.openConnect {
		if ep.EndpointTag == tag {
			return ep
		}
	}
	return nil
}

// TriggerOpenConnectChallenge puts an OpenConnect endpoint into auth-pending with a fresh challenge ID.
func (e *StateEngine) TriggerOpenConnectChallenge(tag, kind string, singleStep bool) error {
	e.mu.Lock()
	ep := e.findOpenConnectLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openconnect endpoint not found: "+tag)
	}
	seq := e.nextSeq
	e.nextSeq++
	ep.State = "auth-pending"
	ep.Error = ""
	ep.TunnelInfo = nil
	switch strings.ToLower(strings.TrimSpace(kind)) {
	case "", "form":
		if singleStep {
			ep.Step = 0
		} else {
			ep.Step = 1
		}
		ep.AuthChallenge = &OpenConnectChallengeState{
			ID:      fmt.Sprintf("oc-%s-%d", tag, seq),
			Banner:  "Corporate VPN Gateway",
			Message: "Enter your credentials to authenticate.",
			Form: &OpenConnectFormState{
				Fields: []*OpenConnectFormFieldState{
					{
						SubmissionKey: "group_list",
						Name:          "group_list",
						Label:         "Group",
						Kind:          "select",
						Value:         "engineering",
						Options: []OpenConnectFormChoiceState{
							{Value: "engineering", Label: "Engineering"},
							{Value: "contractors", Label: "Contractors"},
						},
					},
					{
						SubmissionKey: "username",
						Name:          "username",
						Label:         "Username",
						Kind:          "text",
						Value:         "alice",
					},
					{
						SubmissionKey: "password",
						Name:          "password",
						Label:         "Password",
						Kind:          "password",
					},
				},
			},
		}
	case "browser":
		ep.Step = 0
		ep.AuthChallenge = &OpenConnectChallengeState{
			ID:      fmt.Sprintf("oc-sso-%s-%d", tag, seq),
			Banner:  "Single Sign-On",
			Message: "Complete SSO in the browser.",
			Browser: &OpenConnectBrowserState{
				URL:                 "https://sso.corp.example.com/authorize?client=anyconnect",
				FinalURL:            "https://vpn.corp.example.com/+CSCOE+/saml_ac_login.html",
				CookieNames:         []string{"webvpn", "webvpnc"},
				EarlyCookieNames:    []string{"saml_nonce"},
				HeaderNames:         []string{"X-Aggregate-Auth"},
				CallbackURLPrefixes: []string{"https://vpn.corp.example.com/+CSCOE+/"},
				CacheID:             fmt.Sprintf("sso-cache-%s", tag),
			},
		}
	default:
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, "kind must be form or browser")
	}
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/openconnect[%s]: authentication challenge started", tag))
	e.mu.Unlock()
	e.OpenConnectBroadcaster.Notify()
	return nil
}

// SubmitOpenConnectAuthResponse processes form or browser SSO submissions.
func (e *StateEngine) SubmitOpenConnectAuthResponse(ctx context.Context, req *daemon.OpenConnectAuthResponseSubmission) error {
	e.mu.Lock()
	ep := e.findOpenConnectLocked(req.EndpointTag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openconnect endpoint not found: "+req.EndpointTag)
	}
	if ep.State != "auth-pending" || ep.AuthChallenge == nil {
		e.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "no pending authentication challenge")
	}
	if ep.AuthChallenge.ID != req.ChallengeID {
		e.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "no pending authentication challenge matching id")
	}

	switch resp := req.Response.(type) {
	case *daemon.OpenConnectAuthResponseSubmission_Form:
		if ep.AuthChallenge.Form == nil || resp.Form == nil {
			e.mu.Unlock()
			return status.Error(codes.InvalidArgument, "expected form response")
		}
		vals := resp.Form.Values
		// Validate submitted values keyed by submissionKey
		invalid := false
		for _, f := range ep.AuthChallenge.Form.Fields {
			v := vals[f.SubmissionKey]
			if f.Kind == "password" && (v == "" || v == "wrong") {
				invalid = true
			}
			if (f.SubmissionKey == "otp_code" || f.Name == "otp") && (v == "" || v == "000000" || v == "wrong") {
				invalid = true
			}
		}
		if invalid {
			seq := e.nextSeq
			e.nextSeq++
			ep.AuthChallenge.ID = fmt.Sprintf("oc-retry-%s-%d", ep.EndpointTag, seq)
			ep.AuthChallenge.Error = "invalid credentials, please try again"
			e.appendLogLocked(daemon.LogLevel_WARN, fmt.Sprintf("endpoint/openconnect[%s]: authentication failed, issuing retry challenge", ep.EndpointTag))
			e.mu.Unlock()
			e.OpenConnectBroadcaster.Notify()
			return nil
		}
		if ep.Step == 1 {
			seq := e.nextSeq
			e.nextSeq++
			ep.Step = 2
			ep.AuthChallenge = &OpenConnectChallengeState{
				ID:      fmt.Sprintf("oc-mfa-%s-%d", ep.EndpointTag, seq),
				Banner:  "Multi-Factor Authentication",
				Message: "Enter your one-time verification code.",
				Form: &OpenConnectFormState{
					Fields: []*OpenConnectFormFieldState{
						{
							SubmissionKey: "otp_code",
							Name:          "otp",
							Label:         "Verification Code",
							Kind:          "text",
						},
					},
				},
			}
			e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/openconnect[%s]: advancing to MFA challenge", ep.EndpointTag))
			e.mu.Unlock()
			e.OpenConnectBroadcaster.Notify()
			return nil
		}

	case *daemon.OpenConnectAuthResponseSubmission_Browser:
		if ep.AuthChallenge.Browser == nil || resp.Browser == nil {
			e.mu.Unlock()
			return status.Error(codes.InvalidArgument, "expected browser response")
		}
		if len(resp.Browser.Cookies) == 0 && len(resp.Browser.Headers) == 0 && resp.Browser.FinalURL == "" {
			seq := e.nextSeq
			e.nextSeq++
			ep.AuthChallenge.ID = fmt.Sprintf("oc-sso-retry-%s-%d", ep.EndpointTag, seq)
			ep.AuthChallenge.Error = "missing browser SSO session cookies or headers"
			e.mu.Unlock()
			e.OpenConnectBroadcaster.Notify()
			return nil
		}

	default:
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, "missing authentication response")
	}

	// Valid submission: transition "connecting" -> "connected"
	ep.AuthChallenge = nil
	ep.Step = 0
	ep.State = "connecting"
	ep.Error = ""
	isStatic := e.staticMode
	isFast := e.fastTests
	e.mu.Unlock()
	e.OpenConnectBroadcaster.Notify()

	if !isStatic {
		d := 40 * time.Millisecond
		if isFast {
			d = 5 * time.Millisecond
		}
		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}

	e.mu.Lock()
	if ep := e.findOpenConnectLocked(req.EndpointTag); ep != nil && ep.State == "connecting" {
		ep.State = "connected"
		ep.TunnelInfo = &OpenConnectTunnelState{
			Server:         "vpn.corp.example.com:443",
			Flavor:         "anyconnect",
			Transport:      "dtls",
			IPv4:           []string{"10.200.1.42/24"},
			IPv6:           []string{"fd00:200::42/64"},
			DNS:            []string{"10.200.0.2", "10.200.0.3"},
			MTU:            1360,
			ConnectedSince: e.nowLocked().Unix(),
		}
		e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/openconnect[%s]: connected", ep.EndpointTag))
	}
	e.mu.Unlock()
	e.OpenConnectBroadcaster.Notify()
	return nil
}

// CancelOpenConnectAuthChallenge cancels an active OpenConnect auth challenge.
func (e *StateEngine) CancelOpenConnectAuthChallenge(tag, challengeID string) error {
	e.mu.Lock()
	ep := e.findOpenConnectLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openconnect endpoint not found: "+tag)
	}
	if ep.AuthChallenge == nil || (challengeID != "" && ep.AuthChallenge.ID != challengeID) {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openconnect challenge not found: "+challengeID)
	}
	ep.AuthChallenge = nil
	ep.Step = 0
	ep.State = "error"
	ep.Error = "authentication cancelled"
	ep.TunnelInfo = nil
	e.appendLogLocked(daemon.LogLevel_WARN, fmt.Sprintf("endpoint/openconnect[%s]: authentication cancelled", tag))
	e.mu.Unlock()
	e.OpenConnectBroadcaster.Notify()
	return nil
}

// OpenVPNSnapshot returns deep copies of all OpenVPN endpoints.
func (e *StateEngine) OpenVPNSnapshot() []*OpenVPNEndpointState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*OpenVPNEndpointState, len(e.openVPN))
	for i, ep := range e.openVPN {
		cp := *ep
		if ep.Challenge != nil {
			ch := *ep.Challenge
			cp.Challenge = &ch
		}
		if ep.TunnelInfo != nil {
			ti := *ep.TunnelInfo
			ti.IPv4 = append([]string(nil), ep.TunnelInfo.IPv4...)
			ti.IPv6 = append([]string(nil), ep.TunnelInfo.IPv6...)
			ti.DNS = append([]string(nil), ep.TunnelInfo.DNS...)
			cp.TunnelInfo = &ti
		}
		out[i] = &cp
	}
	return out
}

func (e *StateEngine) findOpenVPNLocked(tag string) *OpenVPNEndpointState {
	for _, ep := range e.openVPN {
		if ep.EndpointTag == tag {
			return ep
		}
	}
	return nil
}

// TriggerOpenVPNChallenge puts an OpenVPN endpoint into auth-pending with the requested kind.
func (e *StateEngine) TriggerOpenVPNChallenge(tag, kind string, deadlineSeconds int64) error {
	if kind == "" {
		kind = "credentials"
	}
	if !IsValidOpenVPNChallengeKind(kind) {
		return status.Error(codes.InvalidArgument, "invalid OpenVPN challenge kind: "+kind)
	}
	e.mu.Lock()
	ep := e.findOpenVPNLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openvpn endpoint not found: "+tag)
	}
	seq := e.nextSeq
	e.nextSeq++
	ep.State = "auth-pending"
	ep.Error = ""
	ep.TunnelInfo = nil

	var deadline int64
	if deadlineSeconds > 0 {
		deadline = time.Now().Unix() + deadlineSeconds
	} else if !e.staticMode && deadlineSeconds == 0 && (kind == "secret" || kind == "open-url") {
		deadline = time.Now().Unix() + 300
	}

	ch := &OpenVPNChallengeState{
		ID:       fmt.Sprintf("ovpn-%s-%d", tag, seq),
		Kind:     kind,
		Deadline: deadline,
	}
	switch kind {
	case "credentials":
		ch.Username = "alice"
		ch.Message = "Enter OpenVPN credentials."
		ch.SecretMessage = "OTP Token"
		ch.Echo = true
	case "secret":
		ch.Username = "alice"
		ch.Message = "Enter authenticator code"
		ch.SecretMessage = "Authenticator Code"
		ch.Echo = true
	case "open-url":
		ch.Message = "Complete authentication in browser."
		ch.URL = fmt.Sprintf("https://sso.example.com/openvpn/webauth?id=%s", ch.ID)
	case "message":
		ch.Message = "Security check approved on external device."
	}
	ep.Challenge = ch
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/openvpn-client[%s]: challenge (%s) triggered", tag, kind))
	e.mu.Unlock()
	e.OpenVPNBroadcaster.Notify()
	return nil
}

// SubmitOpenVPNChallengeResponse validates an OpenVPN challenge submission.
func (e *StateEngine) SubmitOpenVPNChallengeResponse(ctx context.Context, req *daemon.OpenVPNChallengeSubmission) error {
	e.mu.Lock()
	ep := e.findOpenVPNLocked(req.EndpointTag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openvpn endpoint not found: "+req.EndpointTag)
	}
	if ep.State != "auth-pending" || ep.Challenge == nil {
		e.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "no pending challenge")
	}
	if ep.Challenge.ID != req.ChallengeID {
		e.mu.Unlock()
		return status.Error(codes.FailedPrecondition, "no pending challenge matching id")
	}

	invalid := false
	switch ep.Challenge.Kind {
	case "credentials":
		if req.Password == "" || req.Password == "wrong" || req.Secret == "000000" {
			invalid = true
		}
	case "secret":
		if req.Secret == "" || req.Secret == "000000" || req.Secret == "wrong" {
			invalid = true
		}
	}
	if invalid {
		seq := e.nextSeq
		e.nextSeq++
		ep.Challenge.ID = fmt.Sprintf("ovpn-retry-%s-%d", ep.EndpointTag, seq)
		ep.Challenge.PreviousError = "AUTH_FAILED: invalid credentials or OTP code"
		e.appendLogLocked(daemon.LogLevel_WARN, fmt.Sprintf("endpoint/openvpn-client[%s]: challenge rejected, issuing retry ID", ep.EndpointTag))
		e.mu.Unlock()
		e.OpenVPNBroadcaster.Notify()
		return nil
	}

	ep.Challenge = nil
	ep.State = "connecting"
	ep.Error = ""
	isStatic := e.staticMode
	isFast := e.fastTests
	e.mu.Unlock()
	e.OpenVPNBroadcaster.Notify()

	if !isStatic {
		d := 40 * time.Millisecond
		if isFast {
			d = 5 * time.Millisecond
		}
		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}

	e.mu.Lock()
	if ep := e.findOpenVPNLocked(req.EndpointTag); ep != nil && ep.State == "connecting" {
		ep.State = "connected"
		ep.TunnelInfo = &OpenVPNTunnelState{
			Server:         "ovpn.corp.example.com:1194",
			Network:        "10.8.0.0/24",
			Cipher:         "AES-256-GCM",
			IPv4:           []string{"10.8.0.14/24"},
			IPv6:           []string{"fd00:8::14/64"},
			DNS:            []string{"10.8.0.1"},
			MTU:            1420,
			ConnectedSince: e.nowLocked().Unix(),
		}
		e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/openvpn-client[%s]: connected", ep.EndpointTag))
	}
	e.mu.Unlock()
	e.OpenVPNBroadcaster.Notify()
	return nil
}

// CancelOpenVPNChallenge cancels an active OpenVPN challenge and transitions to error.
func (e *StateEngine) CancelOpenVPNChallenge(tag, challengeID string) error {
	e.mu.Lock()
	ep := e.findOpenVPNLocked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openvpn endpoint not found: "+tag)
	}
	if ep.Challenge == nil || (challengeID != "" && ep.Challenge.ID != challengeID) {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "openvpn challenge not found: "+challengeID)
	}
	ep.Challenge = nil
	ep.State = "error"
	ep.Error = "authentication cancelled"
	ep.TunnelInfo = nil
	e.appendLogLocked(daemon.LogLevel_WARN, fmt.Sprintf("endpoint/openvpn-client[%s]: authentication cancelled", tag))
	e.mu.Unlock()
	e.OpenVPNBroadcaster.Notify()
	return nil
}

// IKEv2Snapshot returns deep copies of all IKEv2 endpoints.
func (e *StateEngine) IKEv2Snapshot() []*IKEv2EndpointState {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*IKEv2EndpointState, len(e.ikev2))
	for i, ep := range e.ikev2 {
		cp := *ep
		if ep.TunnelInfo != nil {
			ti := *ep.TunnelInfo
			ti.IPv4 = append([]string(nil), ep.TunnelInfo.IPv4...)
			ti.IPv6 = append([]string(nil), ep.TunnelInfo.IPv6...)
			ti.DNS = append([]string(nil), ep.TunnelInfo.DNS...)
			cp.TunnelInfo = &ti
		}
		out[i] = &cp
	}
	return out
}

func (e *StateEngine) findIKEv2Locked(tag string) *IKEv2EndpointState {
	for _, ep := range e.ikev2 {
		if ep.EndpointTag == tag {
			return ep
		}
	}
	return nil
}

// IKEv2TunnelUpdateRequest overrides tunnel info fields on IKEv2 state transitions.
type IKEv2TunnelUpdateRequest struct {
	Server        string   `json:"server,omitempty"`
	Transport     string   `json:"transport,omitempty"`
	LocalAddress  string   `json:"localAddress,omitempty"`
	RemoteAddress string   `json:"remoteAddress,omitempty"`
	IPv4          []string `json:"ipv4,omitempty"`
	IPv6          []string `json:"ipv6,omitempty"`
	DNS           []string `json:"dns,omitempty"`
	MTU           uint32   `json:"mtu,omitempty"`
}

// IKEv2StateUpdateRequest controls POST /_mock/events/ikev2/{tag}/state.
type IKEv2StateUpdateRequest struct {
	State      string                    `json:"state"` // "connecting", "connected", "error"
	Error      string                    `json:"error,omitempty"`
	LastError  string                    `json:"lastError,omitempty"`
	TunnelInfo *IKEv2TunnelUpdateRequest `json:"tunnelInfo,omitempty"`
}

// UpdateIKEv2State transitions an IKEv2 endpoint's state and broadcasts SubscribeIKEv2Status.
func (e *StateEngine) UpdateIKEv2State(tag string, req IKEv2StateUpdateRequest) error {
	e.mu.Lock()
	ep := e.findIKEv2Locked(tag)
	if ep == nil {
		e.mu.Unlock()
		return status.Error(codes.NotFound, "ikev2 endpoint not found: "+tag)
	}
	stateName := strings.TrimSpace(req.State)
	if !IsValidIKEv2State(stateName) {
		e.mu.Unlock()
		return status.Error(codes.InvalidArgument, "invalid ikev2 state: "+req.State)
	}

	switch stateName {
	case "connecting":
		ep.State = "connecting"
		ep.Error = ""
		ep.TunnelInfo = nil
		if req.LastError != "" {
			ep.LastError = req.LastError
		}
	case "connected":
		ep.State = "connected"
		ep.Error = ""
		if req.LastError != "" {
			ep.LastError = req.LastError
		}
		ti := &IKEv2TunnelState{
			Server:         "ikev2.corp.example.com:4500",
			Transport:      "udp-encap",
			LocalAddress:   "192.0.2.10:4500",
			RemoteAddress:  "198.51.100.25:4500",
			IPv4:           []string{"10.210.0.18/24"},
			IPv6:           []string{"fd00:210::18/64"},
			DNS:            []string{"10.210.0.1"},
			MTU:            1380,
			ConnectedSince: e.nowLocked().Unix(),
		}
		if req.TunnelInfo != nil {
			if req.TunnelInfo.Server != "" {
				ti.Server = req.TunnelInfo.Server
			}
			if req.TunnelInfo.Transport != "" {
				ti.Transport = req.TunnelInfo.Transport
			}
			if req.TunnelInfo.LocalAddress != "" {
				ti.LocalAddress = req.TunnelInfo.LocalAddress
			}
			if req.TunnelInfo.RemoteAddress != "" {
				ti.RemoteAddress = req.TunnelInfo.RemoteAddress
			}
			if len(req.TunnelInfo.IPv4) > 0 {
				ti.IPv4 = append([]string(nil), req.TunnelInfo.IPv4...)
			}
			if len(req.TunnelInfo.IPv6) > 0 {
				ti.IPv6 = append([]string(nil), req.TunnelInfo.IPv6...)
			}
			if len(req.TunnelInfo.DNS) > 0 {
				ti.DNS = append([]string(nil), req.TunnelInfo.DNS...)
			}
			if req.TunnelInfo.MTU > 0 {
				ti.MTU = req.TunnelInfo.MTU
			}
		}
		ep.TunnelInfo = ti
	case "error":
		ep.State = "error"
		ep.TunnelInfo = nil
		errMsg := req.Error
		if errMsg == "" {
			errMsg = "IKEv2 connection failed"
		}
		ep.Error = errMsg
		if req.LastError != "" {
			ep.LastError = req.LastError
		} else if ep.LastError == "" {
			ep.LastError = errMsg
		}
	}

	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("endpoint/ikev2-client[%s]: state -> %s", ep.EndpointTag, ep.State))
	e.mu.Unlock()
	e.IKEv2Broadcaster.Notify()
	return nil
}

// USBIPSnapshot returns a deep copy of all USB/IP servers and their devices.
func (e *StateEngine) USBIPSnapshot() []*daemon.USBIPServerStatus {
	e.mu.RLock()
	defer e.mu.RUnlock()

	out := make([]*daemon.USBIPServerStatus, len(e.usbipServers))
	for i, srv := range e.usbipServers {
		devs := make([]*daemon.USBSharedDevice, len(srv.Devices))
		for j, d := range srv.Devices {
			devs[j] = &daemon.USBSharedDevice{
				BusId:       d.BusID,
				StableId:    d.StableID,
				Backend:     d.Backend,
				State:       d.State,
				Descriptor_: cloneUSBDescriptor(d.Descriptor),
			}
		}
		out[i] = &daemon.USBIPServerStatus{
			ServerTag: srv.ServerTag,
			ReadOnly:  srv.ReadOnly,
			Devices:   devs,
		}
	}
	return out
}

func cloneUSBDescriptor(d *daemon.USBDeviceDescriptor) *daemon.USBDeviceDescriptor {
	if d == nil {
		return nil
	}
	cp := *d
	cp.Interfaces = make([]*daemon.USBInterface, len(d.Interfaces))
	for i, iface := range d.Interfaces {
		ic := *iface
		cp.Interfaces[i] = &ic
	}
	return &cp
}

// NextUSBStreamID returns a unique ID for a ProvideUSBDevices bidi stream.
func (e *StateEngine) NextUSBStreamID() uint64 {
	return e.usbStreamID.Add(1)
}

// AttachUSBDevice validates serverTag, allocates a unique virtual busId, registers the device, and broadcasts.
func (e *StateEngine) AttachUSBDevice(streamID uint64, serverTag string, desc *daemon.USBDeviceDescriptor) (string, error) {
	if desc == nil || desc.GetDeviceId() == "" {
		return "", fmt.Errorf("missing device descriptor or deviceId")
	}
	e.mu.Lock()
	var target *USBIPServerState
	for _, srv := range e.usbipServers {
		if srv.ServerTag == serverTag {
			target = srv
			break
		}
	}
	if target == nil {
		e.mu.Unlock()
		return "", fmt.Errorf("usbip-server not found: %s", serverTag)
	}
	if target.ReadOnly {
		e.mu.Unlock()
		return "", fmt.Errorf("usbip-server is read-only: %s", serverTag)
	}

	devNum := e.usbDeviceID.Add(1)
	busID := fmt.Sprintf("9-%d", devNum)
	deviceID := desc.GetDeviceId()
	clonedDesc := cloneUSBDescriptor(desc)

	// Replace existing device with same deviceID on this stream if re-attached
	for i, d := range target.Devices {
		if d.OwnerStreamID == streamID && d.StableID == deviceID {
			target.Devices = append(target.Devices[:i], target.Devices[i+1:]...)
			break
		}
	}

	target.Devices = append(target.Devices, &USBSharedDeviceState{
		BusID:         busID,
		StableID:      deviceID,
		Backend:       daemon.USBBackend_USB_BACKEND_DYNAMIC,
		State:         daemon.USBDeviceState_USB_DEVICE_STATE_IDLE,
		Descriptor:    clonedDesc,
		OwnerStreamID: streamID,
	})
	e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("usbip[%s]: attached dynamic device %s (busId=%s)", serverTag, deviceID, busID))
	e.mu.Unlock()

	e.USBIPBroadcaster.Notify()
	return busID, nil
}

// DetachUSBDevice removes a device belonging to streamID by deviceId.
func (e *StateEngine) DetachUSBDevice(streamID uint64, deviceID string) {
	e.mu.Lock()
	removed := false
	for _, srv := range e.usbipServers {
		for i := len(srv.Devices) - 1; i >= 0; i-- {
			d := srv.Devices[i]
			if d.OwnerStreamID == streamID && d.StableID == deviceID {
				srv.Devices = append(srv.Devices[:i], srv.Devices[i+1:]...)
				removed = true
			}
		}
	}
	if removed {
		e.appendLogLocked(daemon.LogLevel_INFO, fmt.Sprintf("usbip: detached dynamic device %s", deviceID))
	}
	e.mu.Unlock()
	if removed {
		e.USBIPBroadcaster.Notify()
	}
}

// DetachAllUSBDevicesForStream cleans up all devices owned by streamID on stream close/disconnect.
func (e *StateEngine) DetachAllUSBDevicesForStream(streamID uint64) {
	e.mu.Lock()
	removed := false
	for _, srv := range e.usbipServers {
		for i := len(srv.Devices) - 1; i >= 0; i-- {
			if srv.Devices[i].OwnerStreamID == streamID {
				srv.Devices = append(srv.Devices[:i], srv.Devices[i+1:]...)
				removed = true
			}
		}
	}
	e.mu.Unlock()
	if removed {
		e.USBIPBroadcaster.Notify()
	}
}
