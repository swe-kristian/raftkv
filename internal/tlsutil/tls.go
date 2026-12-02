// Copyright (c) 2026 Kristian Raymund A. Espedido
// SPDX-License-Identifier: Apache-2.0

// Package tlsutil builds the TLS configuration every listener and dialer in
// raftkv shares: a certificate and key for this node, and an optional CA
// that turns on mutual authentication so only cluster members can connect.
package tlsutil

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

// Files names the PEM files for a node.
type Files struct {
	Cert string
	Key  string
	// CA is the pool that signs every node's certificate. When set, both
	// the peer and client listeners require a client certificate.
	CA string
}

// Load returns a configuration usable as a server (Certificates, ClientAuth)
// and as a client (RootCAs, Certificates). Nil files return nil, nil, which
// callers treat as plaintext.
func Load(f *Files) (*tls.Config, error) {
	if f == nil || f.Cert == "" || f.Key == "" {
		return nil, nil
	}
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("tls: load key pair: %w", err)
	}
	cfg := &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	}
	if f.CA != "" {
		pem, err := os.ReadFile(f.CA)
		if err != nil {
			return nil, fmt.Errorf("tls: read ca: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("tls: no certificates found in %s", f.CA)
		}
		cfg.RootCAs = pool
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}
