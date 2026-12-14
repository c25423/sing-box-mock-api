package state

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"time"
)

// GenerateSelfSignedCert creates an ECDSA P-256 self-signed X.509 certificate
// and private key in PEM format valid for the supplied DNS names and IPs.
func GenerateSelfSignedCert(domains []string, ips []net.IP, minValidity time.Duration) ([]byte, []byte, error) {
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, fmt.Errorf("generate ecdsa key: %w", err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nil, nil, fmt.Errorf("generate serial: %w", err)
	}

	now := time.Now()
	validity := 90 * 24 * time.Hour
	if minValidity > 0 && validity <= minValidity {
		validity = minValidity + 24*time.Hour
	}

	cn := "localhost"
	if len(domains) > 0 && domains[0] != "" {
		cn = domains[0]
	} else if len(ips) > 0 {
		cn = ips[0].String()
	}

	tmpl := x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   cn,
			Organization: []string{"sing-box-mock-api"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(validity),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              domains,
		IPAddresses:           ips,
	}

	derBytes, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &priv.PublicKey, priv)
	if err != nil {
		return nil, nil, fmt.Errorf("create certificate: %w", err)
	}
	keyBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal private key: %w", err)
	}

	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: derBytes})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})
	return certPEM, keyPEM, nil
}

// DeterministicSSHPublicKey produces a syntactically valid OpenSSH ssh-ed25519
// authorized-key line seeded deterministically by seed and label.
func DeterministicSSHPublicKey(seed int64, label string) string {
	digest := sha256.Sum256([]byte(fmt.Sprintf("sing-box-mock-ssh:%d:%s", seed, label)))
	const keyType = "ssh-ed25519"
	// OpenSSH wire format: string(keyType) || string(32-byte pubkey)
	blob := make([]byte, 0, 4+len(keyType)+4+len(digest))
	blob = binary.BigEndian.AppendUint32(blob, uint32(len(keyType)))
	blob = append(blob, keyType...)
	blob = binary.BigEndian.AppendUint32(blob, uint32(len(digest)))
	blob = append(blob, digest[:]...)
	return keyType + " " + base64.StdEncoding.EncodeToString(blob) + " mock@" + label
}
