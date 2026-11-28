// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kubestate

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// tlsServer serves h with its own self-signed certificate (httptest reuses
// one certificate for every server, which would make the CAs equal).
func tlsServer(t *testing.T, h http.Handler) (*httptest.Server, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, big.NewInt(1<<62))
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "kubestate-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	srv := httptest.NewUnstartedServer(h)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// A rotated cluster CA is picked up without a restart.
func TestClientReloadsRotatedCA(t *testing.T) {
	t.Parallel()
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"kind":"Secret","data":{"k":"dg=="}}`))
	})
	_, oldCA := tlsServer(t, handler)
	newSrv, newCA := tlsServer(t, handler)

	caFile := filepath.Join(t.TempDir(), "ca.crt")
	require.NoError(t, os.WriteFile(caFile, oldCA, 0o600))
	c, err := newClientWithCA(newSrv.URL, caFile, 10*time.Millisecond)
	require.NoError(t, err)

	ref := Ref{Resource: Secrets, Namespace: "ns", Name: "s"}
	_, err = c.Get(context.Background(), ref)
	require.Error(t, err, "the old CA does not trust the new server")

	require.NoError(t, os.WriteFile(caFile, newCA, 0o600))
	time.Sleep(20 * time.Millisecond)
	data, err := c.Get(context.Background(), ref)
	require.NoError(t, err)
	require.Equal(t, []byte("v"), data["k"])

	// A broken CA file keeps the working client.
	require.NoError(t, os.WriteFile(caFile, []byte("garbage"), 0o600))
	time.Sleep(20 * time.Millisecond)
	_, err = c.Get(context.Background(), ref)
	require.NoError(t, err)
}

func TestFieldManagerIsUniqueAndShort(t *testing.T) {
	t.Parallel()
	long := func(c byte) string {
		b := make([]byte, 120)
		for i := range b {
			b[i] = c
		}
		return string(b)
	}
	a := Config{PodNamespace: long('a'), Replica: long('r') + "-0"}
	b := Config{PodNamespace: long('a'), Replica: long('r') + "-1"}
	require.LessOrEqual(t, len(a.fieldManager()), 128)
	require.NotEqual(t, a.fieldManager(), b.fieldManager())
	require.Equal(t, "alertmanager-monitoring.am-0", Config{PodNamespace: "monitoring", Replica: "am-0"}.fieldManager())
}
