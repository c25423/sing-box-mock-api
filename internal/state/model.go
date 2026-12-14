package state

import (
	"fmt"
	"sync"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
	"github.com/c25423/sing-box-mock-api/internal/locale"
)

const (
	// DefaultLogCapacity matches real sing-box's 3,000-entry log ring buffer.
	DefaultLogCapacity = 3000
	// DefaultClosedConnectionsMax bounds historical closed connections retained in memory.
	DefaultClosedConnectionsMax = 200
)

// SignalBroadcaster coalesces snapshot invalidation notifications so slow
// stream subscribers never block state mutations or other subscribers.
type SignalBroadcaster struct {
	mu   sync.Mutex
	seq  uint64
	subs map[chan struct{}]struct{}
}

// NewSignalBroadcaster creates a SignalBroadcaster.
func NewSignalBroadcaster() *SignalBroadcaster {
	return &SignalBroadcaster{
		subs: make(map[chan struct{}]struct{}),
	}
}

// Seq returns the current monotonic notification sequence number.
func (b *SignalBroadcaster) Seq() uint64 {
	b.mu.Lock()
	s := b.seq
	b.mu.Unlock()
	return s
}

// Subscribe returns a coalescing signal channel and an unsubscribe callback.
func (b *SignalBroadcaster) Subscribe() (<-chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
	}
}

// Notify signals all active subscribers without blocking.
func (b *SignalBroadcaster) Notify() {
	b.mu.Lock()
	b.seq++
	for ch := range b.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	b.mu.Unlock()
}

// EventBroadcaster delivers ordered events to subscribers using bounded queues
// that drop oldest unread items rather than blocking writers.
type EventBroadcaster[T any] struct {
	mu      sync.Mutex
	subs    map[chan T]struct{}
	bufSize int
}

// NewEventBroadcaster creates an EventBroadcaster with per-subscriber buffer size.
func NewEventBroadcaster[T any](bufSize int) *EventBroadcaster[T] {
	if bufSize <= 0 {
		bufSize = 64
	}
	return &EventBroadcaster[T]{
		subs:    make(map[chan T]struct{}),
		bufSize: bufSize,
	}
}

// Subscribe returns an event channel and an unsubscribe callback.
func (b *EventBroadcaster[T]) Subscribe() (<-chan T, func()) {
	ch := make(chan T, b.bufSize)
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()
	return ch, func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
	}
}

// Emit broadcasts an event to all subscribers without blocking slow readers.
func (b *EventBroadcaster[T]) Emit(ev T) {
	b.mu.Lock()
	for ch := range b.subs {
		select {
		case ch <- ev:
		default:
			select {
			case <-ch:
			default:
			}
			select {
			case ch <- ev:
			default:
			}
		}
	}
	b.mu.Unlock()
}

// LogEntry represents a buffered log line.
type LogEntry struct {
	Seq     uint64          `json:"seq"`
	Level   daemon.LogLevel `json:"level"`
	Message string          `json:"message"`
}

// LogBuffer maintains a bounded ring buffer of log entries with generation tracking.
type LogBuffer struct {
	capacity   int
	entries    []LogEntry
	nextSeq    uint64
	generation uint64
}

// NewLogBuffer creates a LogBuffer with the specified maximum capacity.
func NewLogBuffer(capacity int) *LogBuffer {
	if capacity <= 0 {
		capacity = DefaultLogCapacity
	}
	return &LogBuffer{
		capacity: capacity,
		nextSeq:  1,
	}
}

// Append adds a log entry and evicts the oldest entry if over capacity.
func (lb *LogBuffer) Append(level daemon.LogLevel, message string) LogEntry {
	entry := LogEntry{
		Seq:     lb.nextSeq,
		Level:   level,
		Message: message,
	}
	lb.nextSeq++
	lb.entries = append(lb.entries, entry)
	if len(lb.entries) > lb.capacity {
		excess := len(lb.entries) - lb.capacity
		lb.entries = append([]LogEntry(nil), lb.entries[excess:]...)
	}
	return entry
}

// Clear empties the log buffer and bumps its generation so subscribers emit reset: true.
func (lb *LogBuffer) Clear() {
	lb.entries = nil
	lb.generation++
}

// Snapshot returns a copy of all currently buffered entries along with the latest sequence and generation.
func (lb *LogBuffer) Snapshot() ([]LogEntry, uint64, uint64) {
	out := make([]LogEntry, len(lb.entries))
	copy(out, lb.entries)
	return out, lb.nextSeq - 1, lb.generation
}

// Since returns entries added after lastSeq, or a full reset snapshot if the generation changed.
func (lb *LogBuffer) Since(lastSeq uint64, lastGen uint64) (entries []LogEntry, reset bool, newSeq uint64, newGen uint64) {
	newGen = lb.generation
	newSeq = lb.nextSeq - 1
	if lastGen != lb.generation {
		out := make([]LogEntry, len(lb.entries))
		copy(out, lb.entries)
		return out, true, newSeq, newGen
	}
	if lastSeq >= newSeq {
		return nil, false, newSeq, newGen
	}
	for _, entry := range lb.entries {
		if entry.Seq > lastSeq {
			entries = append(entries, entry)
		}
	}
	return entries, false, newSeq, newGen
}

// ServiceStatusState represents the simulated sing-box lifecycle state.
type ServiceStatusState struct {
	Status       daemon.ServiceStatus_Type
	ErrorMessage string
}

// OutboundState represents an outbound or endpoint in SubscribeOutbounds and GroupItems.
type OutboundState struct {
	Tag          string
	Type         string
	URLTestTime  int64 // Unix seconds
	URLTestDelay int32 // milliseconds; 0 = untested/timeout
	Unreachable  bool  // when true, URLTest simulates timeout (delay=0)
	IsEndpoint   bool  // endpoints appear in SubscribeOutbounds but not as normal proxy nodes
}

// GroupState represents an outbound group (selector or urltest).
type GroupState struct {
	Tag        string
	Type       string // lowercase wire type: "selector", "urltest"
	Selectable bool
	Selected   string
	IsExpand   bool
	Items      []string // ordered member tags
}

// ProcessInfoState holds process metadata attached to a Connection.
type ProcessInfoState struct {
	ProcessID    uint32
	UserID       int32
	UserName     string
	ProcessPath  string
	PackageNames []string
}

// ConnectionState holds an active or closed connection.
type ConnectionState struct {
	ID            string
	Inbound       string
	InboundType   string
	IPVersion     int32
	Network       string
	Source        string
	Destination   string
	Domain        string
	Protocol      string
	User          string
	FromOutbound  string
	CreatedAtMs   int64 // Unix milliseconds
	ClosedAtMs    int64 // 0 while active; Unix milliseconds once closed
	UplinkTotal   int64
	DownlinkTotal int64
	Rule          string
	Outbound      string
	OutboundType  string
	ChainList     []string // leaf-first, outer-group-last
	ProcessInfo   *ProcessInfoState
}

// ConnectionDomainEvent is emitted to SubscribeConnections subscribers on live new/close/reset.
type ConnectionDomainEvent struct {
	Reset      bool
	Type       daemon.ConnectionEventType
	ID         string
	Connection *ConnectionState
	ClosedAtMs int64
}

// DeprecatedWarningState represents a deprecation notice.
type DeprecatedWarningState struct {
	Message           string
	Impending         bool
	MigrationLink     string
	Description       string
	DeprecatedVersion string
	ScheduledVersion  string
}

// LocalizedMessage returns the localized deprecation message matching sing-box's formatting.
func (w *DeprecatedWarningState) LocalizedMessage(loc *locale.Locale) string {
	if loc == nil {
		return w.Message
	}
	if w.Description != "" && w.DeprecatedVersion != "" && w.ScheduledVersion != "" {
		if w.MigrationLink != "" {
			return fmt.Sprintf(loc.DeprecatedMessage, w.Description, w.DeprecatedVersion, w.ScheduledVersion)
		}
		return fmt.Sprintf(loc.DeprecatedMessageNoLink, w.Description, w.DeprecatedVersion, w.ScheduledVersion)
	}
	return w.Message
}

// NotificationEventState represents a send or cancel notification event.
type NotificationEventState struct {
	Cancel     bool
	Identifier string
	TypeName   string
	TypeID     int32
	Title      string
	Subtitle   string
	Body       string
	OpenURL    string
}

// TailscalePeerState mirrors daemon.TailscalePeer.
type TailscalePeerState struct {
	HostName        string
	DNSName         string
	OS              string
	TailscaleIPs    []string
	Online          bool
	ExitNode        bool
	ExitNodeOption  bool
	Active          bool
	RxBytes         int64
	TxBytes         int64
	KeyExpiry       int64 // Unix seconds
	StableID        string
	Expired         bool
	SSHHostKeys     []string
	ShareeNode      bool
	LastSeen        int64 // Unix seconds
	CanReceiveFiles bool
}

// TailscaleUserGroupState mirrors daemon.TailscaleUserGroup.
type TailscaleUserGroupState struct {
	UserID        int64
	LoginName     string
	DisplayName   string
	ProfilePicURL string
	Peers         []*TailscalePeerState
}

// TaildropFileState holds an inbox file and its actual bytes.
type TaildropFileState struct {
	Name       string
	Size       int64
	SenderName string
	ModifiedAt int64 // Unix seconds
	Content    []byte
}

// TaildropReceivingState holds an in-progress incoming Taildrop file transfer.
type TaildropReceivingState struct {
	Name          string
	Size          int64
	ReceivedBytes int64
	SenderID      string
	SenderName    string
	SenderSeq     uint64
}

// TaildropInboxState tracks received and incoming files for a Tailscale endpoint.
type TaildropInboxState struct {
	Files       []*TaildropFileState
	Receiving   []*TaildropReceivingState
	UnreadCount int32
}

// TailscaleEndpointState holds full state for a mock Tailscale endpoint.
type TailscaleEndpointState struct {
	EndpointTag    string
	BackendState   string
	AuthURL        string
	NetworkName    string
	MagicDNSSuffix string
	Self           *TailscalePeerState
	UserGroups     []*TailscaleUserGroupState
	ExitNode       *TailscalePeerState
	KeyAuth        bool
	CanShareFiles  bool
	CertDomains    []string
	Inbox          *TaildropInboxState
}

// OpenConnectChallengeState holds an active OpenConnect auth challenge.
type OpenConnectChallengeState struct {
	ID      string
	Banner  string
	Message string
	Error   string
	Form    *OpenConnectFormState
	Browser *OpenConnectBrowserState
}

// OpenConnectFormState holds fields for a form challenge.
type OpenConnectFormState struct {
	Fields []*OpenConnectFormFieldState
}

// OpenConnectFormFieldState mirrors daemon.OpenConnectAuthFormField.
type OpenConnectFormFieldState struct {
	SubmissionKey string
	Name          string
	Label         string
	Kind          string
	Value         string
	Options       []OpenConnectFormChoiceState
}

// OpenConnectFormChoiceState mirrors daemon.OpenConnectAuthFormChoice.
type OpenConnectFormChoiceState struct {
	Value string
	Label string
}

// OpenConnectBrowserState mirrors daemon.OpenConnectBrowserRequest.
type OpenConnectBrowserState struct {
	URL                 string
	FinalURL            string
	CookieNames         []string
	EarlyCookieNames    []string
	HeaderNames         []string
	CallbackURLPrefixes []string
	CacheID             string
}

// OpenConnectTunnelState mirrors daemon.OpenConnectTunnelInfo.
type OpenConnectTunnelState struct {
	Server         string
	Flavor         string
	Transport      string
	IPv4           []string
	IPv6           []string
	DNS            []string
	MTU            uint32
	ConnectedSince int64 // Unix seconds
}

// OpenConnectEndpointState holds a mock OpenConnect endpoint.
type OpenConnectEndpointState struct {
	EndpointTag   string
	State         string
	AuthChallenge *OpenConnectChallengeState
	Error         string
	TunnelInfo    *OpenConnectTunnelState
	Step          int
}

// OpenVPNChallengeState mirrors daemon.OpenVPNChallenge.
type OpenVPNChallengeState struct {
	ID            string
	Kind          string
	Username      string
	Message       string
	URL           string
	SecretMessage string
	Echo          bool
	PreviousError string
	Deadline      int64 // Unix seconds; 0 = none
}

// OpenVPNTunnelState mirrors daemon.OpenVPNTunnelInfo.
type OpenVPNTunnelState struct {
	Server         string
	Network        string
	Cipher         string
	IPv4           []string
	IPv6           []string
	DNS            []string
	MTU            uint32
	ConnectedSince int64 // Unix seconds
}

// OpenVPNEndpointState holds a mock OpenVPN endpoint.
type OpenVPNEndpointState struct {
	EndpointTag string
	State       string
	Challenge   *OpenVPNChallengeState
	Error       string
	TunnelInfo  *OpenVPNTunnelState
}

// USBSharedDeviceState represents a USB/IP shared device.
type USBSharedDeviceState struct {
	BusID         string
	StableID      string
	Backend       daemon.USBBackend
	State         daemon.USBDeviceState
	Descriptor    *daemon.USBDeviceDescriptor
	OwnerStreamID uint64
}

// USBIPServerState represents a USB/IP server and its shared devices.
type USBIPServerState struct {
	ServerTag string
	ReadOnly  bool
	Devices   []*USBSharedDeviceState
}

// IKEv2TunnelState mirrors daemon.IKEv2TunnelInfo.
type IKEv2TunnelState struct {
	Server         string
	Transport      string
	LocalAddress   string
	RemoteAddress  string
	IPv4           []string
	IPv6           []string
	DNS            []string
	MTU            uint32
	ConnectedSince int64 // Unix seconds
}

// IKEv2EndpointState holds a mock IKEv2 client endpoint.
type IKEv2EndpointState struct {
	EndpointTag string
	State       string // "connecting", "connected", "error"
	Error       string
	LastError   string
	TunnelInfo  *IKEv2TunnelState
}
