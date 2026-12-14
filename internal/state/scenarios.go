package state

import (
	"fmt"
	"math/rand"
	"time"

	"github.com/c25423/sing-box-mock-api/internal/daemon"
)

// ScenarioNames lists all built-in scenario names.
var ScenarioNames = []string{
	"full",
	"minimal",
	"auth-challenges",
	"degraded",
	"empty",
}

// IsValidScenario returns true if name is one of the built-in scenarios.
func IsValidScenario(name string) bool {
	for _, s := range ScenarioNames {
		if s == name {
			return true
		}
	}
	return false
}

// fixedStaticEpoch ensures --static --seed <N> produces byte-for-byte identical snapshots across runs.
var fixedStaticEpoch = time.Date(2026, 1, 15, 12, 0, 0, 0, time.UTC)

// ScenarioData holds the complete initial domain state for a built-in scenario or fixture.
type ScenarioData struct {
	ServiceStatus       ServiceStatusState
	DefaultLogLevel     daemon.LogLevel
	ClashModes          []string
	CurrentClashMode    string
	Outbounds           []*OutboundState
	Groups              []*GroupState
	Connections         []*ConnectionState
	ClosedConnections   []*ConnectionState
	Logs                []LogEntry
	Warnings            []*DeprecatedWarningState
	ActiveNotifications []*NotificationEventState
	Tailscale           []*TailscaleEndpointState
	OpenConnect         []*OpenConnectEndpointState
	OpenVPN             []*OpenVPNEndpointState
	IKEv2               []*IKEv2EndpointState
	USBIPServers        []*USBIPServerState
	MemoryBytes         uint64
	Goroutines          int32
	StartedAtMs         int64
}

// BuildScenario generates a reproducible initial state for the named scenario.
func BuildScenario(name string, seed int64, staticMode bool, now time.Time) (*ScenarioData, error) {
	if !IsValidScenario(name) {
		return nil, fmt.Errorf("unknown scenario %q (valid: full, minimal, auth-challenges, degraded, empty)", name)
	}
	baseTime := now
	if staticMode {
		baseTime = fixedStaticEpoch
	}
	rng := rand.New(rand.NewSource(seed))

	switch name {
	case "full":
		return buildFullScenario(seed, baseTime, staticMode, rng), nil
	case "minimal":
		return buildMinimalScenario(baseTime, rng), nil
	case "auth-challenges":
		return buildAuthChallengesScenario(seed, baseTime, staticMode, rng), nil
	case "degraded":
		return buildDegradedScenario(seed, baseTime, rng), nil
	case "empty":
		return buildEmptyScenario(baseTime), nil
	default:
		return nil, fmt.Errorf("unknown scenario %q", name)
	}
}

func buildCoreOutbounds(baseSec int64, degraded bool) ([]*OutboundState, []*GroupState) {
	jpDelay := int32(42)
	usDelay := int32(145)
	sgDelay := int32(88)
	hkDelay := int32(64)
	ukDelay := int32(940)
	nlDelay := int32(1680)
	caDelay := int32(230)
	autoSelected := "jp-01"
	if degraded {
		jpDelay = 0
		sgDelay = 1920
		hkDelay = 1280
		autoSelected = "us-01"
	}

	outbounds := []*OutboundState{
		{Tag: "proxy", Type: "selector", URLTestTime: baseSec - 30, URLTestDelay: jpDelay},
		{Tag: "auto", Type: "urltest", URLTestTime: baseSec - 30, URLTestDelay: jpDelay},
		{Tag: "streaming", Type: "selector", URLTestTime: baseSec - 45, URLTestDelay: usDelay},
		{Tag: "jp-01", Type: "shadowsocks", URLTestTime: baseSec - 30, URLTestDelay: jpDelay, Unreachable: degraded},
		{Tag: "us-01", Type: "vless", URLTestTime: baseSec - 30, URLTestDelay: usDelay},
		{Tag: "sg-01", Type: "vmess", URLTestTime: baseSec - 30, URLTestDelay: sgDelay},
		{Tag: "hk-01", Type: "trojan", URLTestTime: baseSec - 30, URLTestDelay: hkDelay},
		{Tag: "uk-01", Type: "hysteria2", URLTestTime: baseSec - 45, URLTestDelay: ukDelay},
		{Tag: "nl-01", Type: "tuic", URLTestTime: baseSec - 60, URLTestDelay: nlDelay},
		{Tag: "ca-01", Type: "anytls", URLTestTime: baseSec - 60, URLTestDelay: caDelay},
		{Tag: "wg-01", Type: "wireguard", URLTestTime: baseSec - 60, URLTestDelay: 175},
		{Tag: "masque-01", Type: "masque-client", URLTestTime: baseSec - 60, URLTestDelay: 112},
		{Tag: "tailcat-01", Type: "tailcat", URLTestTime: baseSec - 60, URLTestDelay: 98},
		{Tag: "de-timeout", Type: "vless", URLTestTime: 0, URLTestDelay: 0, Unreachable: true},
		{Tag: "direct", Type: "direct", URLTestTime: baseSec - 15, URLTestDelay: 12},
		{Tag: "block", Type: "block"},
	}

	groups := []*GroupState{
		{
			Tag:        "proxy",
			Type:       "selector",
			Selectable: true,
			Selected:   "auto",
			IsExpand:   true,
			Items:      []string{"auto", "jp-01", "us-01", "sg-01", "hk-01", "uk-01", "nl-01", "ca-01", "wg-01", "masque-01", "tailcat-01", "de-timeout", "direct"},
		},
		{
			Tag:        "auto",
			Type:       "urltest",
			Selectable: false,
			Selected:   autoSelected,
			IsExpand:   false,
			Items:      []string{"jp-01", "us-01", "sg-01", "hk-01", "de-timeout"},
		},
		{
			Tag:        "streaming",
			Type:       "selector",
			Selectable: true,
			Selected:   "us-01",
			IsExpand:   false,
			Items:      []string{"us-01", "jp-01", "sg-01", "uk-01", "direct"},
		},
	}
	return outbounds, groups
}

func buildSampleConnections(baseMs int64, rng *rand.Rand) ([]*ConnectionState, []*ConnectionState) {
	jitter := func(base int64) int64 {
		return base + int64(rng.Intn(4096))
	}

	active := []*ConnectionState{
		{
			ID:            "11111111-1111-4111-8111-000000000001",
			Inbound:       "tun-in",
			InboundType:   "tun",
			IPVersion:     4,
			Network:       "tcp",
			Source:        "172.19.0.1:52314",
			Destination:   "140.82.121.4:443",
			Domain:        "github.com",
			Protocol:      "tls",
			CreatedAtMs:   baseMs - 45_000,
			UplinkTotal:   jitter(128_400),
			DownlinkTotal: jitter(1_842_000),
			Rule:          "domain_suffix=github.com => route(proxy)",
			Outbound:      "jp-01",
			OutboundType:  "shadowsocks",
			ChainList:     []string{"jp-01", "auto", "proxy"},
			ProcessInfo: &ProcessInfoState{
				ProcessID:   4102,
				UserID:      501,
				UserName:    "alice",
				ProcessPath: "/Applications/Safari.app/Contents/MacOS/Safari",
			},
		},
		{
			ID:            "11111111-1111-4111-8111-000000000002",
			Inbound:       "tun-in",
			InboundType:   "tun",
			IPVersion:     6,
			Network:       "udp",
			Source:        "[fdfe:dcba:9876::1]:58102",
			Destination:   "[2606:4700::6810:84e5]:443",
			Domain:        "cloudflare.com",
			Protocol:      "quic",
			CreatedAtMs:   baseMs - 32_000,
			UplinkTotal:   jitter(64_200),
			DownlinkTotal: jitter(924_100),
			Rule:          "protocol=quic => route(proxy)",
			Outbound:      "us-01",
			OutboundType:  "vless",
			ChainList:     []string{"us-01", "streaming"},
			ProcessInfo: &ProcessInfoState{
				ProcessID:    8812,
				PackageNames: []string{"com.example.browser"},
			},
		},
		{
			ID:            "11111111-1111-4111-8111-000000000003",
			Inbound:       "mixed-in",
			InboundType:   "mixed",
			IPVersion:     4,
			Network:       "tcp",
			Source:        "127.0.0.1:61204",
			Destination:   "93.184.216.34:80",
			Domain:        "example.org",
			Protocol:      "http",
			User:          "dev-user",
			FromOutbound:  "relay-in",
			CreatedAtMs:   baseMs - 21_000,
			UplinkTotal:   jitter(18_900),
			DownlinkTotal: jitter(210_500),
			Rule:          "clash_mode=Rule => route(direct)",
			Outbound:      "direct",
			OutboundType:  "direct",
			ChainList:     []string{"direct"},
		},
		{
			ID:            "11111111-1111-4111-8111-000000000004",
			Inbound:       "tun-in",
			InboundType:   "tun",
			IPVersion:     4,
			Network:       "udp",
			Source:        "172.19.0.1:49811",
			Destination:   "1.1.1.1:53",
			Domain:        "api.tailscale.com",
			Protocol:      "dns",
			CreatedAtMs:   baseMs - 14_000,
			UplinkTotal:   jitter(4_200),
			DownlinkTotal: jitter(9_800),
			Rule:          "protocol=dns => route(direct)",
			Outbound:      "direct",
			OutboundType:  "direct",
			ChainList:     []string{"direct"},
			ProcessInfo: &ProcessInfoState{
				ProcessID:   302,
				UserID:      0,
				UserName:    "root",
				ProcessPath: "/usr/local/bin/sing-box",
			},
		},
		{
			ID:            "11111111-1111-4111-8111-000000000005",
			Inbound:       "tun-in",
			InboundType:   "tun",
			IPVersion:     4,
			Network:       "tcp",
			Source:        "172.19.0.1:55120",
			Destination:   "151.101.1.69:443",
			Domain:        "pkg.go.dev",
			Protocol:      "tls",
			CreatedAtMs:   baseMs - 9_500,
			UplinkTotal:   jitter(52_100),
			DownlinkTotal: jitter(1_150_000),
			Rule:          "final",
			Outbound:      "jp-01",
			OutboundType:  "shadowsocks",
			ChainList:     []string{"jp-01", "auto", "proxy"},
			ProcessInfo: &ProcessInfoState{
				ProcessID:   7450,
				UserID:      501,
				UserName:    "alice",
				ProcessPath: "/usr/local/go/bin/go",
			},
		},
		{
			ID:            "11111111-1111-4111-8111-000000000006",
			Inbound:       "tun-in",
			InboundType:   "tun",
			IPVersion:     4,
			Network:       "udp",
			Source:        "172.19.0.1:56200",
			Destination:   "198.51.100.44:443",
			Domain:        "cdn.example.net",
			Protocol:      "quic",
			CreatedAtMs:   baseMs - 5_000,
			UplinkTotal:   jitter(18_400),
			DownlinkTotal: jitter(340_000),
			Rule:          "domain_suffix=example.net => route(proxy)",
			Outbound:      "masque-01",
			OutboundType:  "masque-client",
			ChainList:     []string{"masque-01", "proxy"},
		},
	}

	closed := []*ConnectionState{
		{
			ID:            "11111111-1111-4111-8111-000000000091",
			Inbound:       "tun-in",
			InboundType:   "tun",
			IPVersion:     4,
			Network:       "tcp",
			Source:        "172.19.0.1:50001",
			Destination:   "142.250.72.14:443",
			Domain:        "youtube.com",
			Protocol:      "tls",
			CreatedAtMs:   baseMs - 120_000,
			ClosedAtMs:    baseMs - 65_000,
			UplinkTotal:   412_000,
			DownlinkTotal: 8_420_000,
			Rule:          "geosite=youtube => route(streaming)",
			Outbound:      "us-01",
			OutboundType:  "vless",
			ChainList:     []string{"us-01", "streaming"},
			ProcessInfo: &ProcessInfoState{
				ProcessID:   4102,
				UserID:      501,
				UserName:    "alice",
				ProcessPath: "/Applications/Safari.app/Contents/MacOS/Safari",
			},
		},
		{
			ID:            "11111111-1111-4111-8111-000000000092",
			Inbound:       "mixed-in",
			InboundType:   "mixed",
			IPVersion:     6,
			Network:       "tcp",
			Source:        "[::1]:54901",
			Destination:   "[2a00:1450:4001:827::200e]:443",
			Domain:        "fonts.googleapis.com",
			Protocol:      "tls",
			CreatedAtMs:   baseMs - 95_000,
			ClosedAtMs:    baseMs - 72_000,
			UplinkTotal:   12_300,
			DownlinkTotal: 194_000,
			Rule:          "final",
			Outbound:      "sg-01",
			OutboundType:  "vmess",
			ChainList:     []string{"sg-01", "proxy"},
		},
	}
	return active, closed
}

func buildFullLogs() []LogEntry {
	return []LogEntry{
		{Seq: 1, Level: daemon.LogLevel_INFO, Message: "\x1b[32mINFO\x1b[0m[0000] router: loaded 3 outbound groups and 11 outbounds"},
		{Seq: 2, Level: daemon.LogLevel_DEBUG, Message: "\x1b[36mDEBUG\x1b[0m[0000] inbound/tun[tun-in]: interface mtu=9000 inet4=172.19.0.1/30"},
		{Seq: 3, Level: daemon.LogLevel_INFO, Message: "\x1b[32mINFO\x1b[0m[0001] sing-box started (mock simulation engine ready)"},
		{Seq: 4, Level: daemon.LogLevel_INFO, Message: "outbound/urltest[auto]: selected jp-01 (42ms)"},
		{Seq: 5, Level: daemon.LogLevel_WARN, Message: "\x1b[33mWARN\x1b[0m[0002] outbound/vless[de-timeout]: healthcheck timed out"},
		{Seq: 6, Level: daemon.LogLevel_INFO, Message: "endpoint/tailscale[ts-main]: connected as workstation.tail12345.ts.net"},
		{Seq: 7, Level: daemon.LogLevel_ERROR, Message: "\x1b[31mERROR\x1b[0m[0003] connection/11111111: upstream reset by peer (recovered)"},
		{Seq: 8, Level: daemon.LogLevel_DEBUG, Message: "dns: cached query api.tailscale.com -> 192.200.0.1"},
	}
}

func samplePNGBytes() []byte {
	// Valid 1x1 transparent PNG
	return []byte{
		0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
		0x89, 0x00, 0x00, 0x00, 0x0d, 0x49, 0x44, 0x41,
		0x54, 0x78, 0x9c, 0x63, 0x60, 0x00, 0x00, 0x00,
		0x02, 0x00, 0x01, 0xe5, 0x27, 0xde, 0xfc, 0x00,
		0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
		0x42, 0x60, 0x82,
	}
}

func buildPrimaryTailscaleEndpoint(seed int64, baseSec int64, degraded bool) *TailscaleEndpointState {
	exitPeer := &TailscalePeerState{
		HostName:        "tokyo-exit",
		DNSName:         "tokyo-exit.tail12345.ts.net.",
		OS:              "linux",
		TailscaleIPs:    []string{"100.64.0.10", "fd7a:115c:a1e0::10"},
		Online:          !degraded,
		ExitNode:        !degraded,
		ExitNodeOption:  true,
		Active:          !degraded,
		RxBytes:         14_820_100,
		TxBytes:         6_340_520,
		KeyExpiry:       baseSec + 90*86400,
		StableID:        "peer-tokyo-exit",
		Expired:         false,
		SSHHostKeys:     []string{DeterministicSSHPublicKey(seed, "tokyo-exit")},
		ShareeNode:      false,
		LastSeen:        baseSec - 15,
		CanReceiveFiles: true,
	}
	laptopPeer := &TailscalePeerState{
		HostName:        "macbook-pro",
		DNSName:         "macbook-pro.tail12345.ts.net.",
		OS:              "macOS",
		TailscaleIPs:    []string{"100.64.0.11", "fd7a:115c:a1e0::11"},
		Online:          true,
		ExitNode:        false,
		ExitNodeOption:  false,
		Active:          true,
		RxBytes:         4_120_000,
		TxBytes:         1_980_000,
		KeyExpiry:       0,
		StableID:        "peer-macbook-pro",
		Expired:         false,
		SSHHostKeys:     []string{DeterministicSSHPublicKey(seed, "macbook-pro")},
		ShareeNode:      false,
		LastSeen:        baseSec - 5,
		CanReceiveFiles: true,
	}
	offlinePeer := &TailscalePeerState{
		HostName:        "nas-backup",
		DNSName:         "nas-backup.tail12345.ts.net.",
		OS:              "linux",
		TailscaleIPs:    []string{"100.64.0.12", "fd7a:115c:a1e0::12"},
		Online:          false,
		ExitNode:        false,
		ExitNodeOption:  true,
		Active:          false,
		RxBytes:         980_000,
		TxBytes:         420_000,
		KeyExpiry:       baseSec + 30*86400,
		StableID:        "peer-nas-backup",
		Expired:         false,
		SSHHostKeys:     []string{DeterministicSSHPublicKey(seed, "nas-backup")},
		ShareeNode:      false,
		LastSeen:        baseSec - 7200,
		CanReceiveFiles: false,
	}
	sharedPeer := &TailscalePeerState{
		HostName:        "partner-gw",
		DNSName:         "partner-gw.tail99999.ts.net.",
		OS:              "linux",
		TailscaleIPs:    []string{"100.64.1.20", "fd7a:115c:a1e0::120"},
		Online:          true,
		ExitNode:        false,
		ExitNodeOption:  false,
		Active:          false,
		RxBytes:         512_000,
		TxBytes:         256_000,
		KeyExpiry:       baseSec + 45*86400,
		StableID:        "peer-partner-gw",
		Expired:         false,
		SSHHostKeys:     nil,
		ShareeNode:      true,
		LastSeen:        baseSec - 30,
		CanReceiveFiles: true,
	}
	expiredPeer := &TailscalePeerState{
		HostName:        "legacy-box",
		DNSName:         "legacy-box.tail12345.ts.net.",
		OS:              "linux",
		TailscaleIPs:    []string{"100.64.0.99", "fd7a:115c:a1e0::99"},
		Online:          false,
		ExitNode:        false,
		ExitNodeOption:  false,
		Active:          false,
		RxBytes:         120_000,
		TxBytes:         45_000,
		KeyExpiry:       baseSec - 86400,
		StableID:        "peer-legacy-box",
		Expired:         true,
		SSHHostKeys:     nil,
		ShareeNode:      false,
		LastSeen:        baseSec - 172800,
		CanReceiveFiles: false,
	}

	notesTxt := []byte("sing-box mock Taildrop welcome notes.\nUTF-8 test: 你好世界 / こんにちは / مرحبا\n")
	sampleJSON := []byte("{\n  \"service\": \"sing-box-mock-api\",\n  \"status\": \"ok\",\n  \"features\": [\"taildrop\", \"tailscale-ssh\", \"usbip\"]\n}\n")
	pngBytes := samplePNGBytes()

	var group1Peers []*TailscalePeerState
	if !degraded {
		group1Peers = []*TailscalePeerState{exitPeer, laptopPeer, offlinePeer}
	} else {
		// In degraded scenario, keep online peers before offline/expired peers
		group1Peers = []*TailscalePeerState{laptopPeer, exitPeer, offlinePeer}
	}

	ep := &TailscaleEndpointState{
		EndpointTag:    "ts-main",
		BackendState:   "Running",
		AuthURL:        "",
		NetworkName:    "example.com",
		MagicDNSSuffix: "tail12345.ts.net",
		KeyAuth:        false,
		CanShareFiles:  true,
		CertDomains:    []string{"workstation.tail12345.ts.net", "mock.tail12345.ts.net"},
		Self: &TailscalePeerState{
			HostName:        "workstation",
			DNSName:         "workstation.tail12345.ts.net.",
			OS:              "darwin",
			TailscaleIPs:    []string{"100.64.0.1", "fd7a:115c:a1e0::1"},
			Online:          true,
			ExitNode:        false,
			ExitNodeOption:  false,
			Active:          true,
			RxBytes:         21_400_000,
			TxBytes:         9_120_000,
			KeyExpiry:       baseSec + 180*86400,
			StableID:        "self-workstation",
			SSHHostKeys:     []string{DeterministicSSHPublicKey(seed, "workstation")},
			LastSeen:        baseSec,
			CanReceiveFiles: true,
		},
		UserGroups: []*TailscaleUserGroupState{
			{
				UserID:        1001,
				LoginName:     "alice@example.com",
				DisplayName:   "Alice Example",
				ProfilePicURL: "https://example.com/avatars/alice.png",
				Peers:         group1Peers,
			},
			{
				UserID:        1002,
				LoginName:     "ops@partner.example",
				DisplayName:   "Partner Ops",
				ProfilePicURL: "https://example.com/avatars/ops.png",
				Peers:         []*TailscalePeerState{sharedPeer, expiredPeer},
			},
		},
		Inbox: &TaildropInboxState{
			Files: []*TaildropFileState{
				{
					Name:       "welcome-notes.txt",
					Size:       int64(len(notesTxt)),
					SenderName: "macbook-pro",
					ModifiedAt: baseSec - 600,
					Content:    notesTxt,
				},
				{
					Name:       "routing-sample.json",
					Size:       int64(len(sampleJSON)),
					SenderName: "tokyo-exit",
					ModifiedAt: baseSec - 300,
					Content:    sampleJSON,
				},
				{
					Name:       "badge-preview.png",
					Size:       int64(len(pngBytes)),
					SenderName: "macbook-pro",
					ModifiedAt: baseSec - 120,
					Content:    pngBytes,
				},
			},
			UnreadCount: 2,
		},
	}
	if !degraded {
		ep.ExitNode = exitPeer
	}
	return ep
}

func buildFullScenario(seed int64, baseTime time.Time, _ bool, rng *rand.Rand) *ScenarioData {
	baseSec := baseTime.Unix()
	baseMs := baseTime.UnixMilli()
	outbounds, groups := buildCoreOutbounds(baseSec, false)
	outbounds = append(outbounds,
		&OutboundState{Tag: "ts-main", Type: "tailscale", IsEndpoint: true},
		&OutboundState{Tag: "ts-work", Type: "tailscale", IsEndpoint: true},
		&OutboundState{Tag: "oc-corp", Type: "openconnect", IsEndpoint: true},
		&OutboundState{Tag: "ovpn-corp", Type: "openvpn-client", IsEndpoint: true},
		&OutboundState{Tag: "ikev2-corp", Type: "ikev2-client", IsEndpoint: true},
	)
	activeConns, closedConns := buildSampleConnections(baseMs, rng)

	return &ScenarioData{
		ServiceStatus:    ServiceStatusState{Status: daemon.ServiceStatus_STARTED},
		DefaultLogLevel:  daemon.LogLevel_INFO,
		ClashModes:       []string{"Rule", "Global", "Direct"},
		CurrentClashMode: "Rule",
		Outbounds:        outbounds,
		Groups:           groups,
		Connections:      activeConns,
		ClosedConnections: closedConns,
		Logs:             buildFullLogs(),
		Warnings: []*DeprecatedWarningState{
			{
				Message:           "`stack` option in TUN is deprecated in sing-box 1.15.0 and will be removed in sing-box 1.17.0. Please check the documentation for migration.",
				Impending:         false,
				MigrationLink:     "https://sing-box.sagernet.org/en/docs/migration/#migrate-tun-stack",
				Description:       "`stack` option in TUN",
				DeprecatedVersion: "1.15.0",
				ScheduledVersion:  "1.17.0",
			},
			{
				Message:           "inline ACME options in TLS is deprecated in sing-box 1.14.0 and will be removed in sing-box 1.16.0. Please check the documentation for migration.",
				Impending:         true,
				MigrationLink:     "https://sing-box.sagernet.org/en/docs/migration/#migrate-inline-acme-to-certificate-provider",
				Description:       "inline ACME options in TLS",
				DeprecatedVersion: "1.14.0",
				ScheduledVersion:  "1.16.0",
			},
		},
		Tailscale: []*TailscaleEndpointState{
			buildPrimaryTailscaleEndpoint(seed, baseSec, false),
			{
				EndpointTag:    "ts-work",
				BackendState:   "NeedsLogin",
				AuthURL:        "https://login.tailscale.com/a/mock-ts-work-init",
				NetworkName:    "",
				MagicDNSSuffix: "",
				KeyAuth:        false,
				CanShareFiles:  false,
				Inbox:          &TaildropInboxState{},
			},
		},
		OpenConnect: []*OpenConnectEndpointState{
			{
				EndpointTag: "oc-corp",
				State:       "connected",
				TunnelInfo: &OpenConnectTunnelState{
					Server:         "vpn.corp.example.com:443",
					Flavor:         "anyconnect",
					Transport:      "dtls",
					IPv4:           []string{"10.200.1.42/24"},
					IPv6:           []string{"fd00:200::42/64"},
					DNS:            []string{"10.200.0.2", "10.200.0.3"},
					MTU:            1360,
					ConnectedSince: baseSec - 1800,
				},
			},
		},
		OpenVPN: []*OpenVPNEndpointState{
			{
				EndpointTag: "ovpn-corp",
				State:       "connected",
				TunnelInfo: &OpenVPNTunnelState{
					Server:         "ovpn.corp.example.com:1194",
					Network:        "10.8.0.0/24",
					Cipher:         "AES-256-GCM",
					IPv4:           []string{"10.8.0.14/24"},
					IPv6:           []string{"fd00:8::14/64"},
					DNS:            []string{"10.8.0.1"},
					MTU:            1420,
					ConnectedSince: baseSec - 2400,
				},
			},
		},
		IKEv2: []*IKEv2EndpointState{
			{
				EndpointTag: "ikev2-corp",
				State:       "connected",
				TunnelInfo: &IKEv2TunnelState{
					Server:         "ikev2.corp.example.com:4500",
					Transport:      "udp-encap",
					LocalAddress:   "192.0.2.10:4500",
					RemoteAddress:  "198.51.100.25:4500",
					IPv4:           []string{"10.210.0.18/24"},
					IPv6:           []string{"fd00:210::18/64"},
					DNS:            []string{"10.210.0.1"},
					MTU:            1380,
					ConnectedSince: baseSec - 1500,
				},
			},
		},
		USBIPServers: []*USBIPServerState{
			{
				ServerTag: "usbip-dynamic",
				ReadOnly:  false,
				Devices: []*USBSharedDeviceState{
					{
						BusID:    "1-1",
						StableID: "yubikey-001",
						Backend:  daemon.USBBackend_USB_BACKEND_DYNAMIC,
						State:    daemon.USBDeviceState_USB_DEVICE_STATE_IDLE,
						Descriptor: &daemon.USBDeviceDescriptor{
							DeviceId:           "1-1",
							BusNum:             1,
							DevNum:             2,
							Speed:              2, // Full
							VendorId:           0x1050,
							ProductId:          0x0407,
							BcdDevice:          0x0543,
							DeviceClass:        0x00,
							DeviceSubClass:     0x00,
							DeviceProtocol:     0x00,
							ConfigurationValue: 1,
							NumConfigurations:  1,
							Interfaces: []*daemon.USBInterface{
								{InterfaceClass: 0x0b, InterfaceSubClass: 0x00, InterfaceProtocol: 0x00},
								{InterfaceClass: 0x03, InterfaceSubClass: 0x00, InterfaceProtocol: 0x00},
							},
							Serial:  "21409876",
							Product: "YubiKey 5C NFC",
						},
					},
					{
						BusID:    "1-2",
						StableID: "rtl-sdr-002",
						Backend:  daemon.USBBackend_USB_BACKEND_DYNAMIC,
						State:    daemon.USBDeviceState_USB_DEVICE_STATE_ATTACHED,
						Descriptor: &daemon.USBDeviceDescriptor{
							DeviceId:           "1-2",
							BusNum:             1,
							DevNum:             3,
							Speed:              3, // High
							VendorId:           0x0bda,
							ProductId:          0x2838,
							BcdDevice:          0x0100,
							DeviceClass:        0x00,
							DeviceSubClass:     0x00,
							DeviceProtocol:     0x00,
							ConfigurationValue: 1,
							NumConfigurations:  1,
							Interfaces: []*daemon.USBInterface{
								{InterfaceClass: 0xff, InterfaceSubClass: 0xff, InterfaceProtocol: 0xff},
							},
							Serial:  "00000001",
							Product: "RTL2838UHIDIR DVB-T",
						},
					},
					{
						BusID:    "2-1",
						StableID: "flash-003",
						Backend:  daemon.USBBackend_USB_BACKEND_DYNAMIC,
						State:    daemon.USBDeviceState_USB_DEVICE_STATE_UNAVAILABLE,
						Descriptor: &daemon.USBDeviceDescriptor{
							DeviceId:           "2-1",
							BusNum:             2,
							DevNum:             4,
							Speed:              5, // Super
							VendorId:           0x0781,
							ProductId:          0x5581,
							BcdDevice:          0x0100,
							DeviceClass:        0x00,
							DeviceSubClass:     0x00,
							DeviceProtocol:     0x00,
							ConfigurationValue: 1,
							NumConfigurations:  1,
							Interfaces: []*daemon.USBInterface{
								{InterfaceClass: 0x08, InterfaceSubClass: 0x06, InterfaceProtocol: 0x50},
							},
							Serial:  "4C53000109",
							Product: "SanDisk Ultra USB 3.0",
						},
					},
				},
			},
			{
				ServerTag: "usbip-static",
				ReadOnly:  true,
				Devices: []*USBSharedDeviceState{
					{
						BusID:    "3-1",
						StableID: "smartcard-101",
						Backend:  daemon.USBBackend_USB_BACKEND_LINUX_SYSFS,
						State:    daemon.USBDeviceState_USB_DEVICE_STATE_IDLE,
						Descriptor: &daemon.USBDeviceDescriptor{
							DeviceId:           "3-1",
							BusNum:             3,
							DevNum:             2,
							Speed:              2, // Full
							VendorId:           0x08e6,
							ProductId:          0x3437,
							BcdDevice:          0x0200,
							DeviceClass:        0x00,
							DeviceSubClass:     0x00,
							DeviceProtocol:     0x00,
							ConfigurationValue: 1,
							NumConfigurations:  1,
							Interfaces: []*daemon.USBInterface{
								{InterfaceClass: 0x0b, InterfaceSubClass: 0x00, InterfaceProtocol: 0x00},
							},
							Serial:  "GM-884210",
							Product: "Gemalto IDBridge CT30",
						},
					},
					{
						BusID:    "4-1",
						StableID: "uart-102",
						Backend:  daemon.USBBackend_USB_BACKEND_DARWIN_IOKIT,
						State:    daemon.USBDeviceState_USB_DEVICE_STATE_ATTACHED,
						Descriptor: &daemon.USBDeviceDescriptor{
							DeviceId:           "4-1",
							BusNum:             4,
							DevNum:             3,
							Speed:              2, // Full
							VendorId:           0x0403,
							ProductId:          0x6001,
							BcdDevice:          0x0600,
							DeviceClass:        0x00,
							DeviceSubClass:     0x00,
							DeviceProtocol:     0x00,
							ConfigurationValue: 1,
							NumConfigurations:  1,
							Interfaces: []*daemon.USBInterface{
								{InterfaceClass: 0xff, InterfaceSubClass: 0xff, InterfaceProtocol: 0xff},
							},
							Serial:  "FT5A91K2",
							Product: "FTDI FT232R USB UART",
						},
					},
				},
			},
		},
		MemoryBytes: 48 * 1024 * 1024,
		Goroutines:  64,
		StartedAtMs: baseMs - 300_000,
	}
}

func buildMinimalScenario(baseTime time.Time, rng *rand.Rand) *ScenarioData {
	baseSec := baseTime.Unix()
	baseMs := baseTime.UnixMilli()
	outbounds := []*OutboundState{
		{Tag: "proxy", Type: "selector", URLTestTime: baseSec - 20, URLTestDelay: 55},
		{Tag: "auto", Type: "urltest", URLTestTime: baseSec - 20, URLTestDelay: 55},
		{Tag: "jp-01", Type: "shadowsocks", URLTestTime: baseSec - 20, URLTestDelay: 55},
		{Tag: "us-01", Type: "vless", URLTestTime: baseSec - 20, URLTestDelay: 140},
		{Tag: "direct", Type: "direct", URLTestTime: baseSec - 10, URLTestDelay: 12},
	}
	groups := []*GroupState{
		{
			Tag:        "proxy",
			Type:       "selector",
			Selectable: true,
			Selected:   "auto",
			IsExpand:   true,
			Items:      []string{"auto", "jp-01", "us-01", "direct"},
		},
		{
			Tag:        "auto",
			Type:       "urltest",
			Selectable: false,
			Selected:   "jp-01",
			IsExpand:   false,
			Items:      []string{"jp-01", "us-01"},
		},
	}
	activeConns, closedConns := buildSampleConnections(baseMs, rng)
	if len(activeConns) > 2 {
		activeConns = activeConns[:2]
	}
	if len(closedConns) > 1 {
		closedConns = closedConns[:1]
	}
	return &ScenarioData{
		ServiceStatus:     ServiceStatusState{Status: daemon.ServiceStatus_STARTED},
		DefaultLogLevel:   daemon.LogLevel_INFO,
		ClashModes:        []string{"Rule", "Global", "Direct"},
		CurrentClashMode:  "Rule",
		Outbounds:         outbounds,
		Groups:            groups,
		Connections:       activeConns,
		ClosedConnections: closedConns,
		Logs: []LogEntry{
			{Seq: 1, Level: daemon.LogLevel_INFO, Message: "sing-box started (minimal scenario)"},
			{Seq: 2, Level: daemon.LogLevel_INFO, Message: "outbound/urltest[auto]: selected jp-01 (55ms)"},
		},
		MemoryBytes: 32 * 1024 * 1024,
		Goroutines:  42,
		StartedAtMs: baseMs - 60_000,
	}
}

func buildAuthChallengesScenario(_ int64, baseTime time.Time, staticMode bool, rng *rand.Rand) *ScenarioData {
	baseSec := baseTime.Unix()
	baseMs := baseTime.UnixMilli()
	outbounds, groups := buildCoreOutbounds(baseSec, false)
	outbounds = append(outbounds,
		&OutboundState{Tag: "ts-login", Type: "tailscale", IsEndpoint: true},
		&OutboundState{Tag: "ts-reauth", Type: "tailscale", IsEndpoint: true},
		&OutboundState{Tag: "ts-approval", Type: "tailscale", IsEndpoint: true},
		&OutboundState{Tag: "oc-form", Type: "openconnect", IsEndpoint: true},
		&OutboundState{Tag: "oc-sso", Type: "openconnect", IsEndpoint: true},
		&OutboundState{Tag: "ovpn-cred", Type: "openvpn-client", IsEndpoint: true},
		&OutboundState{Tag: "ovpn-sso", Type: "openvpn-client", IsEndpoint: true},
	)
	activeConns, _ := buildSampleConnections(baseMs, rng)
	if len(activeConns) > 2 {
		activeConns = activeConns[:2]
	}

	var deadline int64
	if !staticMode {
		deadline = baseSec + 300
	}

	return &ScenarioData{
		ServiceStatus:    ServiceStatusState{Status: daemon.ServiceStatus_STARTED},
		DefaultLogLevel:  daemon.LogLevel_INFO,
		ClashModes:       []string{"Rule", "Global", "Direct"},
		CurrentClashMode: "Rule",
		Outbounds:        outbounds,
		Groups:           groups,
		Connections:      activeConns,
		Logs: []LogEntry{
			{Seq: 1, Level: daemon.LogLevel_INFO, Message: "sing-box started (auth-challenges scenario)"},
			{Seq: 2, Level: daemon.LogLevel_WARN, Message: "endpoint/tailscale[ts-login]: authentication required"},
			{Seq: 3, Level: daemon.LogLevel_WARN, Message: "endpoint/openconnect[oc-form]: waiting for user authentication"},
			{Seq: 4, Level: daemon.LogLevel_WARN, Message: "endpoint/openvpn-client[ovpn-cred]: waiting for challenge response"},
		},
		ActiveNotifications: []*NotificationEventState{
			{
				Identifier: "tailscale-authentication",
				TypeName:   "Tailscale Authentication Notifications",
				TypeID:     10,
				Title:      "Tailscale Authentication Required",
				Subtitle:   "ts-login",
				Body:       "Open the login URL to authenticate endpoint ts-login.",
				OpenURL:    "https://login.tailscale.com/a/mock-ts-login-init",
			},
		},
		Tailscale: []*TailscaleEndpointState{
			{
				EndpointTag:  "ts-login",
				BackendState: "NeedsLogin",
				AuthURL:      "https://login.tailscale.com/a/mock-ts-login-init",
				KeyAuth:      false,
				Inbox:        &TaildropInboxState{},
			},
			{
				EndpointTag:  "ts-reauth",
				BackendState: "NeedsLogin",
				AuthURL:      "",
				KeyAuth:      false,
				Inbox:        &TaildropInboxState{},
			},
			{
				EndpointTag:  "ts-approval",
				BackendState: "NeedsMachineAuth",
				AuthURL:      "",
				KeyAuth:      false,
				Inbox:        &TaildropInboxState{},
			},
		},
		OpenConnect: []*OpenConnectEndpointState{
			{
				EndpointTag: "oc-form",
				State:       "auth-pending",
				Step:        1,
				AuthChallenge: &OpenConnectChallengeState{
					ID:      "oc-challenge-1",
					Banner:  "Authorized Corporate VPN Access Only",
					Message: "Please enter your corporate credentials.",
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
				},
			},
			{
				EndpointTag: "oc-sso",
				State:       "auth-pending",
				AuthChallenge: &OpenConnectChallengeState{
					ID:      "oc-sso-challenge-1",
					Banner:  "Single Sign-On",
					Message: "Complete SSO in the browser window.",
					Browser: &OpenConnectBrowserState{
						URL:                 "https://sso.corp.example.com/authorize?client=anyconnect",
						FinalURL:            "https://vpn.corp.example.com/+CSCOE+/saml_ac_login.html",
						CookieNames:         []string{"webvpn", "webvpnc"},
						EarlyCookieNames:    []string{"saml_nonce"},
						HeaderNames:         []string{"X-Aggregate-Auth"},
						CallbackURLPrefixes: []string{"https://vpn.corp.example.com/+CSCOE+/"},
						CacheID:             "sso-cache-oc-sso",
					},
				},
			},
		},
		OpenVPN: []*OpenVPNEndpointState{
			{
				EndpointTag: "ovpn-cred",
				State:       "auth-pending",
				Challenge: &OpenVPNChallengeState{
					ID:            "ovpn-challenge-1",
					Kind:          "credentials",
					Username:      "alice",
					Message:       "Enter OpenVPN username, password, and MFA token.",
					SecretMessage: "MFA Code",
					Echo:          true,
					Deadline:      deadline,
				},
			},
			{
				EndpointTag: "ovpn-sso",
				State:       "auth-pending",
				Challenge: &OpenVPNChallengeState{
					ID:       "ovpn-sso-1",
					Kind:     "open-url",
					Message:  "Authenticate via web browser.",
					URL:      "https://sso.example.com/openvpn/webauth?id=ovpn-sso-1",
					Deadline: deadline,
				},
			},
		},
		MemoryBytes: 44 * 1024 * 1024,
		Goroutines:  58,
		StartedAtMs: baseMs - 120_000,
	}
}

func buildDegradedScenario(seed int64, baseTime time.Time, rng *rand.Rand) *ScenarioData {
	baseSec := baseTime.Unix()
	baseMs := baseTime.UnixMilli()
	outbounds, groups := buildCoreOutbounds(baseSec, true)
	outbounds = append(outbounds,
		&OutboundState{Tag: "ts-main", Type: "tailscale", IsEndpoint: true},
		&OutboundState{Tag: "oc-corp", Type: "openconnect", IsEndpoint: true},
		&OutboundState{Tag: "ovpn-corp", Type: "openvpn-client", IsEndpoint: true},
		&OutboundState{Tag: "ikev2-corp", Type: "ikev2-client", IsEndpoint: true},
	)
	activeConns, closedConns := buildSampleConnections(baseMs, rng)

	return &ScenarioData{
		ServiceStatus:     ServiceStatusState{Status: daemon.ServiceStatus_STARTED},
		DefaultLogLevel:   daemon.LogLevel_WARN,
		ClashModes:        []string{"Rule", "Global", "Direct"},
		CurrentClashMode:  "Rule",
		Outbounds:         outbounds,
		Groups:            groups,
		Connections:       activeConns,
		ClosedConnections: closedConns,
		Logs: []LogEntry{
			{Seq: 1, Level: daemon.LogLevel_WARN, Message: "\x1b[33mWARN\x1b[0m[0001] outbound/shadowsocks[jp-01]: probe failed: i/o timeout"},
			{Seq: 2, Level: daemon.LogLevel_ERROR, Message: "\x1b[31mERROR\x1b[0m[0002] endpoint/openconnect[oc-corp]: TLS handshake timeout"},
			{Seq: 3, Level: daemon.LogLevel_ERROR, Message: "\x1b[31mERROR\x1b[0m[0003] endpoint/openvpn-client[ovpn-corp]: AUTH_FAILED received from server"},
			{Seq: 4, Level: daemon.LogLevel_ERROR, Message: "\x1b[31mERROR\x1b[0m[0004] endpoint/ikev2-client[ikev2-corp]: IKE_SA_INIT negotiation failed"},
			{Seq: 5, Level: daemon.LogLevel_WARN, Message: "endpoint/tailscale[ts-main]: peer legacy-box key expired"},
		},
		Warnings: []*DeprecatedWarningState{
			{
				Message:           "inline ACME options in TLS is deprecated in sing-box 1.14.0 and will be removed in sing-box 1.16.0. Please check the documentation for migration.",
				Impending:         true,
				MigrationLink:     "https://sing-box.sagernet.org/en/docs/migration/#migrate-inline-acme-to-certificate-provider",
				Description:       "inline ACME options in TLS",
				DeprecatedVersion: "1.14.0",
				ScheduledVersion:  "1.16.0",
			},
			{
				Message:           "outbound DNS rule item is deprecated in sing-box 1.12.0 and will be removed in sing-box 1.14.0. Please check the documentation for migration.",
				Impending:         true,
				MigrationLink:     "https://sing-box.sagernet.org/en/docs/migration/#migrate-outbound-dns-rule-items-to-domain-resolver",
				Description:       "outbound DNS rule item",
				DeprecatedVersion: "1.12.0",
				ScheduledVersion:  "1.14.0",
			},
		},
		ActiveNotifications: []*NotificationEventState{
			{
				Identifier: "degraded-vpn-error",
				TypeName:   "Endpoint Health Alerts",
				TypeID:     20,
				Title:      "VPN Endpoint Disconnected",
				Subtitle:   "oc-corp",
				Body:       "OpenConnect endpoint oc-corp reported: TLS handshake timeout",
			},
		},
		Tailscale: []*TailscaleEndpointState{
			buildPrimaryTailscaleEndpoint(seed, baseSec, true),
		},
		OpenConnect: []*OpenConnectEndpointState{
			{
				EndpointTag: "oc-corp",
				State:       "error",
				Error:       "TLS handshake timeout contacting vpn.corp.example.com:443",
			},
		},
		OpenVPN: []*OpenVPNEndpointState{
			{
				EndpointTag: "ovpn-corp",
				State:       "error",
				Error:       "AUTH_FAILED: invalid certificate or session expired",
			},
		},
		IKEv2: []*IKEv2EndpointState{
			{
				EndpointTag: "ikev2-corp",
				State:       "error",
				Error:       "IKE_SA_INIT timeout waiting for ikev2.corp.example.com:500",
				LastError:   "peer authentication failed: invalid IDr payload",
			},
		},
		MemoryBytes: 74 * 1024 * 1024,
		Goroutines:  82,
		StartedAtMs: baseMs - 90_000,
	}
}

func buildEmptyScenario(baseTime time.Time) *ScenarioData {
	return &ScenarioData{
		ServiceStatus:    ServiceStatusState{Status: daemon.ServiceStatus_STARTED},
		DefaultLogLevel:  daemon.LogLevel_INFO,
		ClashModes:       []string{"Rule", "Global", "Direct"},
		CurrentClashMode: "Rule",
		MemoryBytes:      18 * 1024 * 1024,
		Goroutines:       24,
		StartedAtMs:      baseTime.UnixMilli(),
	}
}
