package state

import "hash/fnv"

// NetworkQualityProfile defines deterministic simulated results for an outbound.
type NetworkQualityProfile struct {
	IdleLatencyMs    int32
	DownloadCapacity int64 // bits/sec
	UploadCapacity   int64 // bits/sec
	DownloadRPM      int32
	UploadRPM        int32
	Error            string
}

// STUNProfile defines deterministic simulated NAT discovery results for an outbound.
// Note: NATMapping uses sing-box's exact offset (0=Unknown, 2=EI, 3=AD, 4=APD; 1 is unused).
// NATFiltering uses 0=Unknown, 1=EI, 2=AD, 3=APD.
type STUNProfile struct {
	ExternalAddr     string
	LatencyMs        int32
	NATMapping       int32
	NATFiltering     int32
	NATTypeSupported bool
	Error            string
}

// ResolveNetworkQualityProfile returns a deterministic diagnostic profile for outboundTag.
func ResolveNetworkQualityProfile(outboundTag, outboundType string, unreachable bool) NetworkQualityProfile {
	if unreachable {
		return NetworkQualityProfile{
			Error: "dial tcp: i/o timeout",
		}
	}
	switch {
	case outboundTag == "" || outboundTag == "direct" || outboundType == "direct":
		return NetworkQualityProfile{
			IdleLatencyMs:    12,
			DownloadCapacity: 820_000_000,
			UploadCapacity:   410_000_000,
			DownloadRPM:      1420,
			UploadRPM:        1180,
		}
	case outboundType == "block":
		return NetworkQualityProfile{
			Error: "connection blocked by outbound",
		}
	default:
		h := hashString(outboundTag)
		dlMbps := 120 + int64(h%280)
		ulMbps := 45 + int64((h>>4)%140)
		idleMs := int32(28 + (h % 95))
		dlRPM := int32(420 + (h % 680))
		ulRPM := int32(310 + ((h >> 3) % 520))
		return NetworkQualityProfile{
			IdleLatencyMs:    idleMs,
			DownloadCapacity: dlMbps * 1_000_000,
			UploadCapacity:   ulMbps * 1_000_000,
			DownloadRPM:      dlRPM,
			UploadRPM:        ulRPM,
		}
	}
}

// ResolveSTUNProfile returns a deterministic NAT discovery profile for outboundTag.
func ResolveSTUNProfile(outboundTag, outboundType string, unreachable bool) STUNProfile {
	if unreachable {
		return STUNProfile{
			Error: "stun binding timeout",
		}
	}
	switch {
	case outboundTag == "" || outboundTag == "direct" || outboundType == "direct":
		return STUNProfile{
			ExternalAddr:     "203.0.113.42:51820",
			LatencyMs:        14,
			NATMapping:       2, // Endpoint-Independent
			NATFiltering:     3, // Address-and-Port-Dependent
			NATTypeSupported: true,
		}
	case outboundType == "block":
		return STUNProfile{
			Error: "udp blocked by outbound",
		}
	case outboundType == "shadowsocks" || outboundType == "vmess":
		return STUNProfile{
			ExternalAddr:     "198.51.100.77:41290",
			LatencyMs:        62,
			NATMapping:       4, // Address-and-Port-Dependent
			NATFiltering:     3, // Address-and-Port-Dependent
			NATTypeSupported: true,
		}
	case outboundType == "vless" || outboundType == "trojan":
		return STUNProfile{
			ExternalAddr:     "198.51.100.88:39812",
			LatencyMs:        54,
			NATMapping:       0, // Unknown when NAT type discovery unsupported
			NATFiltering:     0,
			NATTypeSupported: false,
		}
	default:
		h := hashString(outboundTag)
		mappings := []int32{2, 3, 4}
		filterings := []int32{1, 2, 3}
		octet := 10 + (h % 200)
		port := 30000 + (h % 25000)
		return STUNProfile{
			ExternalAddr:     formatIPv4Port(byte(octet), uint16(port)),
			LatencyMs:        int32(25 + (h % 80)),
			NATMapping:       mappings[h%uint32(len(mappings))],
			NATFiltering:     filterings[(h>>2)%uint32(len(filterings))],
			NATTypeSupported: true,
		}
	}
}

func formatIPv4Port(lastOctet byte, port uint16) string {
	return "198.51.100." + itoa(int(lastOctet)) + ":" + itoa(int(port))
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func hashString(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}
