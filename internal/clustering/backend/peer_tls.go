package backend

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

// NewTLSClient verifies peers against only the configured roots. Without a
// bundle (for example on a TLS-enabled single voter) no remote peer is trusted.
func NewTLSClient(token, caFile, certFile, keyFile string) (Client, error) {
	roots := x509.NewCertPool()
	if caFile != "" {
		pem, err := os.ReadFile(caFile)
		if err != nil {
			return Client{}, fmt.Errorf("read cluster peer TLS CA file: %w", err)
		}
		if !roots.AppendCertsFromPEM(pem) {
			return Client{}, fmt.Errorf("cluster peer TLS CA file contains no PEM certificates")
		}
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	if certFile != "" || keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return Client{}, fmt.Errorf("load cluster peer TLS client key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return Client{AuthToken: token, peerTLS: cfg}, nil
}

func (c Client) dialTLS(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	host, port, err := net.SplitHostPort(addr)
	if err != nil || host == "" || strings.ContainsAny(host, "/?#@% ") {
		return nil, fmt.Errorf("cluster peer TLS requires a host:port destination")
	}
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return nil, fmt.Errorf("cluster peer TLS requires a valid peer port")
	}
	cfg := c.peerTLS.Clone()
	cfg.ServerName = host
	// Do not route an authenticated peer connection via ambient proxy settings.
	return grpc.DialContext(ctx, peerDialTarget(addr), grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithNoProxy())
}
