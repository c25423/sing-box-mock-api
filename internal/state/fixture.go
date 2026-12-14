package state

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
)

// Fixture defines a JSON override/seed schema for mock scenario state.
type Fixture struct {
	ServiceStatus    *FixtureServiceStatus      `json:"serviceStatus,omitempty"`
	DefaultLogLevel  string                     `json:"defaultLogLevel,omitempty"`
	ClashModes       []string                   `json:"clashModes,omitempty"`
	CurrentMode      string                     `json:"currentMode,omitempty"`
	Outbounds        []FixtureOutbound          `json:"outbounds,omitempty"`
	Groups           []FixtureGroup             `json:"groups,omitempty"`
	Connections      []FixtureConnection        `json:"connections,omitempty"`
	Logs             []FixtureLog               `json:"logs,omitempty"`
	Warnings         []FixtureWarning           `json:"warnings,omitempty"`
	Tailscale        []FixtureTailscaleEndpoint `json:"tailscale,omitempty"`
	OpenConnect      []FixtureOpenConnect       `json:"openConnect,omitempty"`
	OpenVPN          []FixtureOpenVPN           `json:"openVPN,omitempty"`
	IKEv2            []FixtureIKEv2             `json:"ikev2,omitempty"`
	USBIP            []FixtureUSBIPServer       `json:"usbip,omitempty"`
	MemoryBytes      *uint64                    `json:"memoryBytes,omitempty"`
	Goroutines       *int32                     `json:"goroutines,omitempty"`
}

type FixtureServiceStatus struct {
	Status       string `json:"status"`
	ErrorMessage string `json:"errorMessage,omitempty"`
}

type FixtureOutbound struct {
	Tag          string `json:"tag"`
	Type         string `json:"type"`
	URLTestTime  int64  `json:"urlTestTime,omitempty"`
	URLTestDelay int32  `json:"urlTestDelay,omitempty"`
	Unreachable  bool   `json:"unreachable,omitempty"`
	IsEndpoint   bool   `json:"isEndpoint,omitempty"`
}

type FixtureGroup struct {
	Tag        string   `json:"tag"`
	Type       string   `json:"type"`
	Selectable bool     `json:"selectable"`
	Selected   string   `json:"selected,omitempty"`
	IsExpand   bool     `json:"isExpand,omitempty"`
	Items      []string `json:"items"`
}

type FixtureProcessInfo struct {
	ProcessID    uint32   `json:"processId,omitempty"`
	UserID       int32    `json:"userId,omitempty"`
	UserName     string   `json:"userName,omitempty"`
	ProcessPath  string   `json:"processPath,omitempty"`
	PackageNames []string `json:"packageNames,omitempty"`
}

type FixtureConnection struct {
	ID            string              `json:"id"`
	Inbound       string              `json:"inbound,omitempty"`
	InboundType   string              `json:"inboundType,omitempty"`
	IPVersion     int32               `json:"ipVersion,omitempty"`
	Network       string              `json:"network,omitempty"`
	Source        string              `json:"source,omitempty"`
	Destination   string              `json:"destination,omitempty"`
	Domain        string              `json:"domain,omitempty"`
	Protocol      string              `json:"protocol,omitempty"`
	User          string              `json:"user,omitempty"`
	FromOutbound  string              `json:"fromOutbound,omitempty"`
	CreatedAt     int64               `json:"createdAt,omitempty"`
	ClosedAt      int64               `json:"closedAt,omitempty"`
	UplinkTotal   int64               `json:"uplinkTotal,omitempty"`
	DownlinkTotal int64               `json:"downlinkTotal,omitempty"`
	Rule          string              `json:"rule,omitempty"`
	Outbound      string              `json:"outbound,omitempty"`
	OutboundType  string              `json:"outboundType,omitempty"`
	ChainList     []string            `json:"chainList,omitempty"`
	ProcessInfo   *FixtureProcessInfo `json:"processInfo,omitempty"`
}

type FixtureLog struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}

type FixtureWarning struct {
	Message           string `json:"message,omitempty"`
	Impending         bool   `json:"impending,omitempty"`
	MigrationLink     string `json:"migrationLink,omitempty"`
	Description       string `json:"description,omitempty"`
	DeprecatedVersion string `json:"deprecatedVersion,omitempty"`
	ScheduledVersion  string `json:"scheduledVersion,omitempty"`
}

type FixtureTailscalePeer struct {
	HostName        string   `json:"hostName"`
	DNSName         string   `json:"dnsName,omitempty"`
	OS              string   `json:"os,omitempty"`
	TailscaleIPs    []string `json:"tailscaleIPs,omitempty"`
	Online          bool     `json:"online"`
	ExitNode        bool     `json:"exitNode,omitempty"`
	ExitNodeOption  bool     `json:"exitNodeOption,omitempty"`
	Active          bool     `json:"active,omitempty"`
	RxBytes         int64    `json:"rxBytes,omitempty"`
	TxBytes         int64    `json:"txBytes,omitempty"`
	KeyExpiry       int64    `json:"keyExpiry,omitempty"`
	StableID        string   `json:"stableID"`
	Expired         bool     `json:"expired,omitempty"`
	SSHHostKeys     []string `json:"sshHostKeys,omitempty"`
	ShareeNode      bool     `json:"shareeNode,omitempty"`
	LastSeen        int64    `json:"lastSeen,omitempty"`
	CanReceiveFiles bool     `json:"canReceiveFiles,omitempty"`
}

type FixtureTailscaleUserGroup struct {
	UserID        int64                  `json:"userID"`
	LoginName     string                 `json:"loginName"`
	DisplayName   string                 `json:"displayName,omitempty"`
	ProfilePicURL string                 `json:"profilePicURL,omitempty"`
	Peers         []FixtureTailscalePeer `json:"peers,omitempty"`
}

type FixtureTaildropFile struct {
	Name          string `json:"name"`
	Size          int64  `json:"size,omitempty"`
	SenderName    string `json:"senderName,omitempty"`
	ModifiedAt    int64  `json:"modifiedAt,omitempty"`
	Content       string `json:"content,omitempty"`
	ContentBase64 string `json:"contentBase64,omitempty"`
}

type FixtureTaildropReceiving struct {
	Name          string `json:"name"`
	Size          int64  `json:"size"`
	ReceivedBytes int64  `json:"receivedBytes,omitempty"`
	SenderID      string `json:"senderID"`
	SenderName    string `json:"senderName,omitempty"`
}

type FixtureTailscaleEndpoint struct {
	EndpointTag    string                      `json:"endpointTag"`
	BackendState   string                      `json:"backendState"`
	AuthURL        string                      `json:"authURL,omitempty"`
	NetworkName    string                      `json:"networkName,omitempty"`
	MagicDNSSuffix string                      `json:"magicDNSSuffix,omitempty"`
	Self           *FixtureTailscalePeer       `json:"self,omitempty"`
	UserGroups     []FixtureTailscaleUserGroup `json:"userGroups,omitempty"`
	KeyAuth        bool                        `json:"keyAuth,omitempty"`
	CanShareFiles  bool                        `json:"canShareFiles,omitempty"`
	CertDomains    []string                    `json:"certDomains,omitempty"`
	Files          []FixtureTaildropFile       `json:"files,omitempty"`
	Receiving      []FixtureTaildropReceiving  `json:"receiving,omitempty"`
	UnreadCount    *int32                      `json:"unreadFileCount,omitempty"`
}

type FixtureOpenConnect struct {
	EndpointTag   string                       `json:"endpointTag"`
	State         string                       `json:"state"`
	Error         string                       `json:"error,omitempty"`
	AuthChallenge *FixtureOpenConnectChallenge `json:"authChallenge,omitempty"`
	TunnelInfo    *FixtureOpenConnectTunnel    `json:"tunnelInfo,omitempty"`
}

type FixtureOpenConnectChallenge struct {
	ID      string                     `json:"id,omitempty"`
	Banner  string                     `json:"banner,omitempty"`
	Message string                     `json:"message,omitempty"`
	Error   string                     `json:"error,omitempty"`
	Form    *FixtureOpenConnectForm    `json:"form,omitempty"`
	Browser *FixtureOpenConnectBrowser `json:"browser,omitempty"`
}

type FixtureOpenConnectForm struct {
	Fields []FixtureOpenConnectField `json:"fields"`
}

type FixtureOpenConnectField struct {
	SubmissionKey string                     `json:"submissionKey"`
	Name          string                     `json:"name"`
	Label         string                     `json:"label,omitempty"`
	Kind          string                     `json:"kind"`
	Value         string                     `json:"value,omitempty"`
	Options       []FixtureOpenConnectChoice `json:"options,omitempty"`
}

type FixtureOpenConnectChoice struct {
	Value string `json:"value"`
	Label string `json:"label,omitempty"`
}

type FixtureOpenConnectBrowser struct {
	URL                 string   `json:"url"`
	FinalURL            string   `json:"finalURL,omitempty"`
	CookieNames         []string `json:"cookieNames,omitempty"`
	EarlyCookieNames    []string `json:"earlyCookieNames,omitempty"`
	HeaderNames         []string `json:"headerNames,omitempty"`
	CallbackURLPrefixes []string `json:"callbackURLPrefixes,omitempty"`
	CacheID             string   `json:"cacheID,omitempty"`
}

type FixtureOpenConnectTunnel struct {
	Server         string   `json:"server"`
	Flavor         string   `json:"flavor,omitempty"`
	Transport      string   `json:"transport,omitempty"`
	IPv4           []string `json:"ipv4,omitempty"`
	IPv6           []string `json:"ipv6,omitempty"`
	DNS            []string `json:"dns,omitempty"`
	MTU            uint32   `json:"mtu,omitempty"`
	ConnectedSince int64    `json:"connectedSince,omitempty"`
}

type FixtureOpenVPN struct {
	EndpointTag string                   `json:"endpointTag"`
	State       string                   `json:"state"`
	Error       string                   `json:"error,omitempty"`
	Challenge   *FixtureOpenVPNChallenge `json:"challenge,omitempty"`
	TunnelInfo  *FixtureOpenVPNTunnel    `json:"tunnelInfo,omitempty"`
}

type FixtureOpenVPNChallenge struct {
	ID            string `json:"id,omitempty"`
	Kind          string `json:"kind"`
	Username      string `json:"username,omitempty"`
	Message       string `json:"message,omitempty"`
	URL           string `json:"url,omitempty"`
	SecretMessage string `json:"secretMessage,omitempty"`
	Echo          bool   `json:"echo,omitempty"`
	PreviousError string `json:"previousError,omitempty"`
	Deadline      int64  `json:"deadline,omitempty"`
}

type FixtureOpenVPNTunnel struct {
	Server         string   `json:"server"`
	Network        string   `json:"network,omitempty"`
	Cipher         string   `json:"cipher,omitempty"`
	IPv4           []string `json:"ipv4,omitempty"`
	IPv6           []string `json:"ipv6,omitempty"`
	DNS            []string `json:"dns,omitempty"`
	MTU            uint32   `json:"mtu,omitempty"`
	ConnectedSince int64    `json:"connectedSince,omitempty"`
}

type FixtureIKEv2 struct {
	EndpointTag string             `json:"endpointTag"`
	State       string             `json:"state"`
	Error       string             `json:"error,omitempty"`
	LastError   string             `json:"lastError,omitempty"`
	TunnelInfo  *FixtureIKEv2Tunnel `json:"tunnelInfo,omitempty"`
}

type FixtureIKEv2Tunnel struct {
	Server         string   `json:"server"`
	Transport      string   `json:"transport,omitempty"`
	LocalAddress   string   `json:"localAddress,omitempty"`
	RemoteAddress  string   `json:"remoteAddress,omitempty"`
	IPv4           []string `json:"ipv4,omitempty"`
	IPv6           []string `json:"ipv6,omitempty"`
	DNS            []string `json:"dns,omitempty"`
	MTU            uint32   `json:"mtu,omitempty"`
	ConnectedSince int64    `json:"connectedSince,omitempty"`
}

type FixtureUSBIPServer struct {
	ServerTag string                   `json:"serverTag"`
	ReadOnly  bool                     `json:"readOnly,omitempty"`
	Devices   []FixtureUSBSharedDevice `json:"devices,omitempty"`
}

type FixtureUSBSharedDevice struct {
	BusID      string                       `json:"busId"`
	StableID   string                       `json:"stableId,omitempty"`
	Backend    string                       `json:"backend,omitempty"`
	State      string                       `json:"state,omitempty"`
	Descriptor *FixtureUSBDeviceDescriptor  `json:"descriptor"`
}

type FixtureUSBDeviceDescriptor struct {
	DeviceId           string               `json:"deviceId"`
	BusNum             uint32               `json:"busNum"`
	DevNum             uint32               `json:"devNum"`
	Speed              uint32               `json:"speed"`
	VendorId           uint32               `json:"vendorId"`
	ProductId          uint32               `json:"productId"`
	BcdDevice          uint32               `json:"bcdDevice"`
	DeviceClass        uint32               `json:"deviceClass"`
	DeviceSubClass     uint32               `json:"deviceSubClass"`
	DeviceProtocol     uint32               `json:"deviceProtocol"`
	ConfigurationValue uint32               `json:"configurationValue"`
	NumConfigurations  uint32               `json:"numConfigurations"`
	Interfaces         []FixtureUSBInterface `json:"interfaces,omitempty"`
	Serial             string               `json:"serial,omitempty"`
	Product            string               `json:"product,omitempty"`
}

type FixtureUSBInterface struct {
	InterfaceClass    uint32 `json:"interfaceClass"`
	InterfaceSubClass uint32 `json:"interfaceSubClass"`
	InterfaceProtocol uint32 `json:"interfaceProtocol"`
}

// ParseFixtureFile reads, decodes, and validates a JSON fixture file.
func ParseFixtureFile(path string) (*Fixture, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read fixture file %q: %w", path, err)
	}
	return ParseFixtureJSON(data)
}

// ParseFixtureJSON strictly decodes and validates a JSON fixture payload.
func ParseFixtureJSON(data []byte) (*Fixture, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("fixture JSON cannot be empty")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var f Fixture
	if err := dec.Decode(&f); err != nil {
		return nil, fmt.Errorf("invalid fixture JSON: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("invalid fixture JSON: trailing data after object")
	}
	if err := f.Validate(); err != nil {
		return nil, err
	}
	return &f, nil
}

// Validate checks semantic validity of a Fixture.
func (f *Fixture) Validate() error {
	if f == nil {
		return nil
	}
	if f.ServiceStatus != nil {
		if _, err := ParseServiceStatusType(f.ServiceStatus.Status); err != nil {
			return err
		}
	}
	if f.DefaultLogLevel != "" {
		if _, err := ParseLogLevel(f.DefaultLogLevel); err != nil {
			return err
		}
	}
	if len(f.ClashModes) > 0 && f.CurrentMode != "" {
		found := false
		for _, m := range f.ClashModes {
			if strings.EqualFold(m, f.CurrentMode) {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("fixture currentMode %q is not in clashModes", f.CurrentMode)
		}
	}
	seenOb := make(map[string]bool)
	for i, ob := range f.Outbounds {
		if strings.TrimSpace(ob.Tag) == "" {
			return fmt.Errorf("fixture outbounds[%d].tag is required", i)
		}
		if strings.TrimSpace(ob.Type) == "" {
			return fmt.Errorf("fixture outbounds[%d].type is required", i)
		}
		if seenOb[ob.Tag] {
			return fmt.Errorf("fixture duplicate outbound tag %q", ob.Tag)
		}
		seenOb[ob.Tag] = true
	}
	seenGrp := make(map[string]bool)
	for i, g := range f.Groups {
		if strings.TrimSpace(g.Tag) == "" {
			return fmt.Errorf("fixture groups[%d].tag is required", i)
		}
		if strings.TrimSpace(g.Type) == "" {
			return fmt.Errorf("fixture groups[%d].type is required", i)
		}
		if seenGrp[g.Tag] {
			return fmt.Errorf("fixture duplicate group tag %q", g.Tag)
		}
		seenGrp[g.Tag] = true
	}
	seenConn := make(map[string]bool)
	for i, c := range f.Connections {
		if strings.TrimSpace(c.ID) == "" {
			return fmt.Errorf("fixture connections[%d].id is required", i)
		}
		if seenConn[c.ID] {
			return fmt.Errorf("fixture duplicate connection id %q", c.ID)
		}
		seenConn[c.ID] = true
		if c.UplinkTotal < 0 || c.DownlinkTotal < 0 {
			return fmt.Errorf("fixture connections[%d] totals must be >= 0", i)
		}
	}
	for i, l := range f.Logs {
		if _, err := ParseLogLevel(l.Level); err != nil {
			return fmt.Errorf("fixture logs[%d]: %w", i, err)
		}
	}
	seenTS := make(map[string]bool)
	for i, ep := range f.Tailscale {
		if strings.TrimSpace(ep.EndpointTag) == "" {
			return fmt.Errorf("fixture tailscale[%d].endpointTag is required", i)
		}
		if seenTS[ep.EndpointTag] {
			return fmt.Errorf("fixture duplicate tailscale endpointTag %q", ep.EndpointTag)
		}
		seenTS[ep.EndpointTag] = true
		if !IsValidTailscaleState(ep.BackendState) {
			return fmt.Errorf("fixture tailscale[%d].backendState %q is invalid", i, ep.BackendState)
		}
		for j, file := range ep.Files {
			if strings.TrimSpace(file.Name) == "" {
				return fmt.Errorf("fixture tailscale[%d].files[%d].name is required", i, j)
			}
			if file.Size < 0 {
				return fmt.Errorf("fixture tailscale[%d].files[%d].size must be >= 0", i, j)
			}
			if file.ContentBase64 != "" {
				if _, err := base64.StdEncoding.DecodeString(file.ContentBase64); err != nil {
					return fmt.Errorf("fixture tailscale[%d].files[%d].contentBase64 invalid: %w", i, j, err)
				}
			}
		}
		for j, rec := range ep.Receiving {
			if strings.TrimSpace(rec.Name) == "" || strings.TrimSpace(rec.SenderID) == "" {
				return fmt.Errorf("fixture tailscale[%d].receiving[%d] requires name and senderID", i, j)
			}
			if rec.Size < 0 || rec.ReceivedBytes < 0 {
				return fmt.Errorf("fixture tailscale[%d].receiving[%d] sizes must be >= 0", i, j)
			}
		}
	}
	seenOC := make(map[string]bool)
	for i, ep := range f.OpenConnect {
		if strings.TrimSpace(ep.EndpointTag) == "" {
			return fmt.Errorf("fixture openConnect[%d].endpointTag is required", i)
		}
		if seenOC[ep.EndpointTag] {
			return fmt.Errorf("fixture duplicate openConnect endpointTag %q", ep.EndpointTag)
		}
		seenOC[ep.EndpointTag] = true
		if !IsValidOpenConnectState(ep.State) {
			return fmt.Errorf("fixture openConnect[%d].state %q is invalid", i, ep.State)
		}
		if ep.AuthChallenge != nil && ep.AuthChallenge.Form != nil {
			seenKeys := make(map[string]bool)
			for j, field := range ep.AuthChallenge.Form.Fields {
				if strings.TrimSpace(field.SubmissionKey) == "" {
					return fmt.Errorf("fixture openConnect[%d] field[%d].submissionKey is required", i, j)
				}
				if seenKeys[field.SubmissionKey] {
					return fmt.Errorf("fixture openConnect[%d] duplicate submissionKey %q", i, field.SubmissionKey)
				}
				seenKeys[field.SubmissionKey] = true
				switch field.Kind {
				case "text", "password", "select":
				default:
					return fmt.Errorf("fixture openConnect[%d] field[%d].kind %q is invalid", i, j, field.Kind)
				}
			}
		}
	}
	seenOVPN := make(map[string]bool)
	for i, ep := range f.OpenVPN {
		if strings.TrimSpace(ep.EndpointTag) == "" {
			return fmt.Errorf("fixture openVPN[%d].endpointTag is required", i)
		}
		if seenOVPN[ep.EndpointTag] {
			return fmt.Errorf("fixture duplicate openVPN endpointTag %q", ep.EndpointTag)
		}
		seenOVPN[ep.EndpointTag] = true
		if !IsValidOpenConnectState(ep.State) {
			return fmt.Errorf("fixture openVPN[%d].state %q is invalid", i, ep.State)
		}
		if ep.Challenge != nil {
			if !IsValidOpenVPNChallengeKind(ep.Challenge.Kind) {
				return fmt.Errorf("fixture openVPN[%d].challenge.kind %q is invalid", i, ep.Challenge.Kind)
			}
		}
	}
	seenIKE := make(map[string]bool)
	for i, ep := range f.IKEv2 {
		if strings.TrimSpace(ep.EndpointTag) == "" {
			return fmt.Errorf("fixture ikev2[%d].endpointTag is required", i)
		}
		if seenIKE[ep.EndpointTag] {
			return fmt.Errorf("fixture duplicate ikev2 endpointTag %q", ep.EndpointTag)
		}
		seenIKE[ep.EndpointTag] = true
		if !IsValidIKEv2State(ep.State) {
			return fmt.Errorf("fixture ikev2[%d].state %q is invalid", i, ep.State)
		}
	}
	seenUSB := make(map[string]bool)
	for i, srv := range f.USBIP {
		if strings.TrimSpace(srv.ServerTag) == "" {
			return fmt.Errorf("fixture usbip[%d].serverTag is required", i)
		}
		if seenUSB[srv.ServerTag] {
			return fmt.Errorf("fixture duplicate usbip serverTag %q", srv.ServerTag)
		}
		seenUSB[srv.ServerTag] = true
		for j, dev := range srv.Devices {
			if strings.TrimSpace(dev.BusID) == "" {
				return fmt.Errorf("fixture usbip[%d].devices[%d].busId is required", i, j)
			}
			if dev.Backend != "" {
				if _, err := ParseUSBBackend(dev.Backend); err != nil {
					return fmt.Errorf("fixture usbip[%d].devices[%d]: %w", i, j, err)
				}
			}
			if dev.State != "" {
				if _, err := ParseUSBDeviceState(dev.State); err != nil {
					return fmt.Errorf("fixture usbip[%d].devices[%d]: %w", i, j, err)
				}
			}
		}
	}
	return nil
}

// ApplyFixture overlays validated fixture fields onto a base ScenarioData.
func ApplyFixture(base *ScenarioData, f *Fixture, baseSec int64) (*ScenarioData, error) {
	if f == nil {
		return base, nil
	}
	if f.ServiceStatus != nil {
		st, err := ParseServiceStatusType(f.ServiceStatus.Status)
		if err != nil {
			return nil, err
		}
		base.ServiceStatus = ServiceStatusState{
			Status:       st,
			ErrorMessage: f.ServiceStatus.ErrorMessage,
		}
	}
	if f.DefaultLogLevel != "" {
		lvl, err := ParseLogLevel(f.DefaultLogLevel)
		if err != nil {
			return nil, err
		}
		base.DefaultLogLevel = lvl
	}
	if f.ClashModes != nil {
		base.ClashModes = append([]string(nil), f.ClashModes...)
		if f.CurrentMode == "" && len(base.ClashModes) > 0 {
			base.CurrentClashMode = base.ClashModes[0]
		}
	}
	if f.CurrentMode != "" {
		matched := ""
		for _, m := range base.ClashModes {
			if strings.EqualFold(m, f.CurrentMode) {
				matched = m
				break
			}
		}
		if matched == "" {
			return nil, fmt.Errorf("currentMode %q is not in clashModes", f.CurrentMode)
		}
		base.CurrentClashMode = matched
	}
	if f.Outbounds != nil {
		base.Outbounds = make([]*OutboundState, 0, len(f.Outbounds))
		for _, ob := range f.Outbounds {
			base.Outbounds = append(base.Outbounds, &OutboundState{
				Tag:          ob.Tag,
				Type:         ob.Type,
				URLTestTime:  ob.URLTestTime,
				URLTestDelay: ob.URLTestDelay,
				Unreachable:  ob.Unreachable,
				IsEndpoint:   ob.IsEndpoint,
			})
		}
	}
	if f.Groups != nil {
		base.Groups = make([]*GroupState, 0, len(f.Groups))
		for _, g := range f.Groups {
			sel := g.Selected
			if sel == "" && len(g.Items) > 0 {
				sel = g.Items[0]
			}
			base.Groups = append(base.Groups, &GroupState{
				Tag:        g.Tag,
				Type:       g.Type,
				Selectable: g.Selectable,
				Selected:   sel,
				IsExpand:   g.IsExpand,
				Items:      append([]string(nil), g.Items...),
			})
		}
	}
	if f.Connections != nil {
		base.Connections = nil
		base.ClosedConnections = nil
		for _, c := range f.Connections {
			created := c.CreatedAt
			if created == 0 {
				created = base.StartedAtMs
			}
			var pi *ProcessInfoState
			if c.ProcessInfo != nil {
				pi = &ProcessInfoState{
					ProcessID:    c.ProcessInfo.ProcessID,
					UserID:       c.ProcessInfo.UserID,
					UserName:     c.ProcessInfo.UserName,
					ProcessPath:  c.ProcessInfo.ProcessPath,
					PackageNames: append([]string(nil), c.ProcessInfo.PackageNames...),
				}
			}
			cs := &ConnectionState{
				ID:            c.ID,
				Inbound:       defaultStr(c.Inbound, "tun-in"),
				InboundType:   defaultStr(c.InboundType, "tun"),
				IPVersion:     defaultInt32(c.IPVersion, 4),
				Network:       defaultStr(c.Network, "tcp"),
				Source:        defaultStr(c.Source, "172.19.0.1:50000"),
				Destination:   defaultStr(c.Destination, "93.184.216.34:443"),
				Domain:        c.Domain,
				Protocol:      defaultStr(c.Protocol, "tls"),
				User:          c.User,
				FromOutbound:  c.FromOutbound,
				CreatedAtMs:   created,
				ClosedAtMs:    c.ClosedAt,
				UplinkTotal:   c.UplinkTotal,
				DownlinkTotal: c.DownlinkTotal,
				Rule:          defaultStr(c.Rule, "final"),
				Outbound:      defaultStr(c.Outbound, "direct"),
				OutboundType:  defaultStr(c.OutboundType, "direct"),
				ChainList:     append([]string(nil), c.ChainList...),
				ProcessInfo:   pi,
			}
			if len(cs.ChainList) == 0 {
				cs.ChainList = []string{cs.Outbound}
			}
			if cs.ClosedAtMs > 0 {
				base.ClosedConnections = append(base.ClosedConnections, cs)
			} else {
				base.Connections = append(base.Connections, cs)
			}
		}
	}
	if f.Logs != nil {
		base.Logs = make([]LogEntry, 0, len(f.Logs))
		for i, l := range f.Logs {
			lvl, _ := ParseLogLevel(l.Level)
			base.Logs = append(base.Logs, LogEntry{
				Seq:     uint64(i + 1),
				Level:   lvl,
				Message: l.Message,
			})
		}
	}
	if f.Warnings != nil {
		base.Warnings = make([]*DeprecatedWarningState, 0, len(f.Warnings))
		for _, w := range f.Warnings {
			base.Warnings = append(base.Warnings, &DeprecatedWarningState{
				Message:           w.Message,
				Impending:         w.Impending,
				MigrationLink:     w.MigrationLink,
				Description:       w.Description,
				DeprecatedVersion: w.DeprecatedVersion,
				ScheduledVersion:  w.ScheduledVersion,
			})
		}
	}
	if f.Tailscale != nil {
		base.Tailscale = make([]*TailscaleEndpointState, 0, len(f.Tailscale))
		for _, ep := range f.Tailscale {
			ts := &TailscaleEndpointState{
				EndpointTag:    ep.EndpointTag,
				BackendState:   ep.BackendState,
				AuthURL:        ep.AuthURL,
				NetworkName:    ep.NetworkName,
				MagicDNSSuffix: ep.MagicDNSSuffix,
				Self:           fixturePeerToState(ep.Self),
				KeyAuth:        ep.KeyAuth,
				CanShareFiles:  ep.CanShareFiles,
				CertDomains:    append([]string(nil), ep.CertDomains...),
				Inbox:          &TaildropInboxState{},
			}
			for _, ug := range ep.UserGroups {
				g := &TailscaleUserGroupState{
					UserID:        ug.UserID,
					LoginName:     ug.LoginName,
					DisplayName:   ug.DisplayName,
					ProfilePicURL: ug.ProfilePicURL,
				}
				for i := range ug.Peers {
					p := fixturePeerToState(&ug.Peers[i])
					g.Peers = append(g.Peers, p)
					if p.ExitNode {
						ts.ExitNode = p
					}
				}
				ts.UserGroups = append(ts.UserGroups, g)
			}
			for _, file := range ep.Files {
				var content []byte
				if file.ContentBase64 != "" {
					content, _ = base64.StdEncoding.DecodeString(file.ContentBase64)
				} else if file.Content != "" {
					content = []byte(file.Content)
				} else if file.Size > 0 {
					content = bytes.Repeat([]byte("A"), int(file.Size))
				}
				size := int64(len(content))
				modAt := file.ModifiedAt
				if modAt == 0 {
					modAt = baseSec
				}
				ts.Inbox.Files = append(ts.Inbox.Files, &TaildropFileState{
					Name:       file.Name,
					Size:       size,
					SenderName: defaultStr(file.SenderName, "peer"),
					ModifiedAt: modAt,
					Content:    content,
				})
			}
			for _, rec := range ep.Receiving {
				ts.Inbox.Receiving = append(ts.Inbox.Receiving, &TaildropReceivingState{
					Name:          rec.Name,
					Size:          rec.Size,
					ReceivedBytes: rec.ReceivedBytes,
					SenderID:      rec.SenderID,
					SenderName:    defaultStr(rec.SenderName, rec.SenderID),
				})
			}
			if ep.UnreadCount != nil {
				ts.Inbox.UnreadCount = *ep.UnreadCount
			} else {
				ts.Inbox.UnreadCount = int32(len(ts.Inbox.Files))
			}
			base.Tailscale = append(base.Tailscale, ts)
			ensureEndpointOutbound(base, ts.EndpointTag, "tailscale")
		}
	}
	if f.OpenConnect != nil {
		base.OpenConnect = make([]*OpenConnectEndpointState, 0, len(f.OpenConnect))
		for _, ep := range f.OpenConnect {
			oc := &OpenConnectEndpointState{
				EndpointTag: ep.EndpointTag,
				State:       ep.State,
				Error:       ep.Error,
			}
			if ep.AuthChallenge != nil {
				ch := &OpenConnectChallengeState{
					ID:      defaultStr(ep.AuthChallenge.ID, "oc-challenge-1"),
					Banner:  ep.AuthChallenge.Banner,
					Message: ep.AuthChallenge.Message,
					Error:   ep.AuthChallenge.Error,
				}
				if ep.AuthChallenge.Form != nil {
					ch.Form = &OpenConnectFormState{}
					for _, fld := range ep.AuthChallenge.Form.Fields {
						nf := &OpenConnectFormFieldState{
							SubmissionKey: fld.SubmissionKey,
							Name:          fld.Name,
							Label:         fld.Label,
							Kind:          fld.Kind,
							Value:         fld.Value,
						}
						for _, opt := range fld.Options {
							nf.Options = append(nf.Options, OpenConnectFormChoiceState{
								Value: opt.Value,
								Label: opt.Label,
							})
						}
						ch.Form.Fields = append(ch.Form.Fields, nf)
					}
				}
				if ep.AuthChallenge.Browser != nil {
					b := ep.AuthChallenge.Browser
					ch.Browser = &OpenConnectBrowserState{
						URL:                 b.URL,
						FinalURL:            b.FinalURL,
						CookieNames:         append([]string(nil), b.CookieNames...),
						EarlyCookieNames:    append([]string(nil), b.EarlyCookieNames...),
						HeaderNames:         append([]string(nil), b.HeaderNames...),
						CallbackURLPrefixes: append([]string(nil), b.CallbackURLPrefixes...),
						CacheID:             b.CacheID,
					}
				}
				oc.AuthChallenge = ch
			}
			if ep.TunnelInfo != nil {
				t := ep.TunnelInfo
				since := t.ConnectedSince
				if since == 0 {
					since = baseSec
				}
				oc.TunnelInfo = &OpenConnectTunnelState{
					Server:         t.Server,
					Flavor:         t.Flavor,
					Transport:      t.Transport,
					IPv4:           append([]string(nil), t.IPv4...),
					IPv6:           append([]string(nil), t.IPv6...),
					DNS:            append([]string(nil), t.DNS...),
					MTU:            t.MTU,
					ConnectedSince: since,
				}
			}
			base.OpenConnect = append(base.OpenConnect, oc)
			ensureEndpointOutbound(base, oc.EndpointTag, "openconnect")
		}
	}
	if f.OpenVPN != nil {
		base.OpenVPN = make([]*OpenVPNEndpointState, 0, len(f.OpenVPN))
		for _, ep := range f.OpenVPN {
			ov := &OpenVPNEndpointState{
				EndpointTag: ep.EndpointTag,
				State:       ep.State,
				Error:       ep.Error,
			}
			if ep.Challenge != nil {
				c := ep.Challenge
				ov.Challenge = &OpenVPNChallengeState{
					ID:            defaultStr(c.ID, "ovpn-challenge-1"),
					Kind:          c.Kind,
					Username:      c.Username,
					Message:       c.Message,
					URL:           c.URL,
					SecretMessage: c.SecretMessage,
					Echo:          c.Echo,
					PreviousError: c.PreviousError,
					Deadline:      c.Deadline,
				}
			}
			if ep.TunnelInfo != nil {
				t := ep.TunnelInfo
				since := t.ConnectedSince
				if since == 0 {
					since = baseSec
				}
				ov.TunnelInfo = &OpenVPNTunnelState{
					Server:         t.Server,
					Network:        t.Network,
					Cipher:         t.Cipher,
					IPv4:           append([]string(nil), t.IPv4...),
					IPv6:           append([]string(nil), t.IPv6...),
					DNS:            append([]string(nil), t.DNS...),
					MTU:            t.MTU,
					ConnectedSince: since,
				}
			}
			base.OpenVPN = append(base.OpenVPN, ov)
			ensureEndpointOutbound(base, ov.EndpointTag, "openvpn-client")
		}
	}
	if f.IKEv2 != nil {
		base.IKEv2 = make([]*IKEv2EndpointState, 0, len(f.IKEv2))
		for _, ep := range f.IKEv2 {
			ik := &IKEv2EndpointState{
				EndpointTag: ep.EndpointTag,
				State:       ep.State,
				Error:       ep.Error,
				LastError:   ep.LastError,
			}
			if ep.TunnelInfo != nil {
				t := ep.TunnelInfo
				since := t.ConnectedSince
				if since == 0 {
					since = baseSec
				}
				ik.TunnelInfo = &IKEv2TunnelState{
					Server:         t.Server,
					Transport:      t.Transport,
					LocalAddress:   t.LocalAddress,
					RemoteAddress:  t.RemoteAddress,
					IPv4:           append([]string(nil), t.IPv4...),
					IPv6:           append([]string(nil), t.IPv6...),
					DNS:            append([]string(nil), t.DNS...),
					MTU:            t.MTU,
					ConnectedSince: since,
				}
			}
			base.IKEv2 = append(base.IKEv2, ik)
			ensureEndpointOutbound(base, ik.EndpointTag, "ikev2-client")
		}
	}
	if f.USBIP != nil {
		base.USBIPServers = make([]*USBIPServerState, 0, len(f.USBIP))
		for _, srv := range f.USBIP {
			us := &USBIPServerState{ServerTag: srv.ServerTag, ReadOnly: srv.ReadOnly}
			for _, d := range srv.Devices {
				backend := daemon.USBBackend_USB_BACKEND_DYNAMIC
				if d.Backend != "" {
					backend, _ = ParseUSBBackend(d.Backend)
				}
				st := daemon.USBDeviceState_USB_DEVICE_STATE_IDLE
				if d.State != "" {
					st, _ = ParseUSBDeviceState(d.State)
				}
				var desc *daemon.USBDeviceDescriptor
				if d.Descriptor != nil {
					desc = &daemon.USBDeviceDescriptor{
						DeviceId:           d.Descriptor.DeviceId,
						BusNum:             d.Descriptor.BusNum,
						DevNum:             d.Descriptor.DevNum,
						Speed:              d.Descriptor.Speed,
						VendorId:           d.Descriptor.VendorId,
						ProductId:          d.Descriptor.ProductId,
						BcdDevice:          d.Descriptor.BcdDevice,
						DeviceClass:        d.Descriptor.DeviceClass,
						DeviceSubClass:     d.Descriptor.DeviceSubClass,
						DeviceProtocol:     d.Descriptor.DeviceProtocol,
						ConfigurationValue: d.Descriptor.ConfigurationValue,
						NumConfigurations:  d.Descriptor.NumConfigurations,
						Serial:             d.Descriptor.Serial,
						Product:            d.Descriptor.Product,
					}
					for _, iface := range d.Descriptor.Interfaces {
						desc.Interfaces = append(desc.Interfaces, &daemon.USBInterface{
							InterfaceClass:    iface.InterfaceClass,
							InterfaceSubClass: iface.InterfaceSubClass,
							InterfaceProtocol: iface.InterfaceProtocol,
						})
					}
				}
				us.Devices = append(us.Devices, &USBSharedDeviceState{
					BusID:      d.BusID,
					StableID:   defaultStr(d.StableID, d.BusID),
					Backend:    backend,
					State:      st,
					Descriptor: desc,
				})
			}
			base.USBIPServers = append(base.USBIPServers, us)
		}
	}
	if f.MemoryBytes != nil {
		base.MemoryBytes = *f.MemoryBytes
	}
	if f.Goroutines != nil {
		base.Goroutines = *f.Goroutines
	}
	return base, nil
}

func fixturePeerToState(p *FixtureTailscalePeer) *TailscalePeerState {
	if p == nil {
		return nil
	}
	return &TailscalePeerState{
		HostName:        p.HostName,
		DNSName:         p.DNSName,
		OS:              p.OS,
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
		SSHHostKeys:     append([]string(nil), p.SSHHostKeys...),
		ShareeNode:      p.ShareeNode,
		LastSeen:        p.LastSeen,
		CanReceiveFiles: p.CanReceiveFiles,
	}
}

func ensureEndpointOutbound(data *ScenarioData, tag, typ string) {
	for _, ob := range data.Outbounds {
		if ob.Tag == tag {
			return
		}
	}
	data.Outbounds = append(data.Outbounds, &OutboundState{
		Tag:        tag,
		Type:       typ,
		IsEndpoint: true,
	})
}

func defaultStr(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}

func defaultInt32(v, fallback int32) int32 {
	if v != 0 {
		return v
	}
	return fallback
}

// ParseServiceStatusType parses a string service status name.
func ParseServiceStatusType(s string) (daemon.ServiceStatus_Type, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "IDLE":
		return daemon.ServiceStatus_IDLE, nil
	case "STARTING":
		return daemon.ServiceStatus_STARTING, nil
	case "STARTED":
		return daemon.ServiceStatus_STARTED, nil
	case "STOPPING":
		return daemon.ServiceStatus_STOPPING, nil
	case "FATAL":
		return daemon.ServiceStatus_FATAL, nil
	default:
		return 0, fmt.Errorf("invalid service status %q (expected IDLE, STARTING, STARTED, STOPPING, FATAL)", s)
	}
}

// ParseLogLevel parses a string log level name.
func ParseLogLevel(s string) (daemon.LogLevel, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "PANIC":
		return daemon.LogLevel_PANIC, nil
	case "FATAL":
		return daemon.LogLevel_FATAL, nil
	case "ERROR":
		return daemon.LogLevel_ERROR, nil
	case "WARN", "WARNING":
		return daemon.LogLevel_WARN, nil
	case "INFO":
		return daemon.LogLevel_INFO, nil
	case "DEBUG":
		return daemon.LogLevel_DEBUG, nil
	case "TRACE":
		return daemon.LogLevel_TRACE, nil
	default:
		return 0, fmt.Errorf("invalid log level %q", s)
	}
}

// ParseUSBBackend parses a USBBackend enum string.
func ParseUSBBackend(s string) (daemon.USBBackend, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "USB_BACKEND_UNSPECIFIED", "UNSPECIFIED":
		return daemon.USBBackend_USB_BACKEND_UNSPECIFIED, nil
	case "USB_BACKEND_LINUX_SYSFS", "LINUX_SYSFS", "LINUX-SYSFS":
		return daemon.USBBackend_USB_BACKEND_LINUX_SYSFS, nil
	case "USB_BACKEND_DYNAMIC", "DYNAMIC":
		return daemon.USBBackend_USB_BACKEND_DYNAMIC, nil
	case "USB_BACKEND_DARWIN_IOKIT", "DARWIN_IOKIT", "DARWIN-IOKIT":
		return daemon.USBBackend_USB_BACKEND_DARWIN_IOKIT, nil
	case "USB_BACKEND_WINDOWS_VBOXUSB", "WINDOWS_VBOXUSB", "WINDOWS-VBOXUSB":
		return daemon.USBBackend_USB_BACKEND_WINDOWS_VBOXUSB, nil
	default:
		return 0, fmt.Errorf("invalid usb backend %q", s)
	}
}

// ParseUSBDeviceState parses a USBDeviceState enum string.
func ParseUSBDeviceState(s string) (daemon.USBDeviceState, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "USB_DEVICE_STATE_IDLE", "IDLE":
		return daemon.USBDeviceState_USB_DEVICE_STATE_IDLE, nil
	case "USB_DEVICE_STATE_ATTACHED", "ATTACHED":
		return daemon.USBDeviceState_USB_DEVICE_STATE_ATTACHED, nil
	case "USB_DEVICE_STATE_UNAVAILABLE", "UNAVAILABLE":
		return daemon.USBDeviceState_USB_DEVICE_STATE_UNAVAILABLE, nil
	default:
		return 0, fmt.Errorf("invalid usb device state %q", s)
	}
}

// IsValidTailscaleState returns true for valid sing-box Tailscale backendState values.
func IsValidTailscaleState(state string) bool {
	switch state {
	case "NoState", "InUseOtherUser", "NeedsLogin", "NeedsMachineAuth", "Stopped", "Starting", "Running":
		return true
	default:
		return false
	}
}

// IsValidOpenConnectState returns true for valid OpenConnect/OpenVPN state strings.
func IsValidOpenConnectState(state string) bool {
	switch state {
	case "connecting", "auth-pending", "connected", "error":
		return true
	default:
		return false
	}
}

// IsValidIKEv2State returns true for valid IKEv2 state strings.
func IsValidIKEv2State(state string) bool {
	switch state {
	case "connecting", "connected", "error":
		return true
	default:
		return false
	}
}

// IsValidOpenVPNChallengeKind returns true for valid OpenVPN challenge kinds.
func IsValidOpenVPNChallengeKind(kind string) bool {
	switch kind {
	case "credentials", "secret", "open-url", "message":
		return true
	default:
		return false
	}
}
