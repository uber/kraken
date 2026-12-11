// Copyright (c) 2016-2019 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package httputil

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"

	"github.com/uber/kraken/utils/randutil"
	"github.com/uber/kraken/utils/testutil"
)

func genKeyPair(t *testing.T, caPEM, caKeyPEM, caSercret []byte) (certPEM, keyPEM, secretBytes []byte) {
	require := require.New(t)
	secret := randutil.Text(12)
	priv, err := rsa.GenerateKey(rand.Reader, 4096)
	require.NoError(err)
	pub := priv.Public()
	template := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject: pkix.Name{
			Organization: []string{"kraken"},
			CommonName:   "kraken",
		},
		NotBefore: time.Now().Add(-5 * time.Minute),
		NotAfter:  time.Now().Add(time.Hour * 24 * 180),
		DNSNames:  []string{"kraken"},

		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		BasicConstraintsValid: true,

		// Need for identifying root CA.
		IsCA: caPEM == nil,
	}

	parent := &template
	parentPriv := priv
	// If caPEM is provided, certificate generated should have ca cert as parent.
	if caPEM != nil {
		block, _ := pem.Decode(caPEM)
		require.NotNil(block)
		caCert, err := x509.ParseCertificate(block.Bytes)
		require.NoError(err)
		block, _ = pem.Decode(caKeyPEM)
		require.NotNil(block)
		// x509.DecryptPEMBlock is deprecated, but it replacement requires additional coding and changes in the encryption algorithm.
		// given all the tls tests are skipped, @egorikas didn't feel confident enough to fix the code.
		// so, the lint warning is ignored for now, potentially the tests will be recovered, then the code should be fixed.
		decoded, err := x509.DecryptPEMBlock(block, caSercret) //nolint:staticcheck
		require.NoError(err)
		caKey, err := x509.ParsePKCS1PrivateKey(decoded)
		require.NoError(err)

		parent = caCert
		parentPriv = caKey
	}
	// Certificate should be signed with parent certificate, parent private key and child public key.
	// If the certificate is self-signed, parent is an empty template, and parent private key is the private key of the public key.
	derBytes, err := x509.CreateCertificate(rand.Reader, &template, parent, pub, parentPriv)
	require.NoError(err)

	// Encode cert and key to PEM format.
	cert := &bytes.Buffer{}
	require.NoError(pem.Encode(cert, &pem.Block{Type: "CERTIFICATE", Bytes: derBytes}))
	// x509.EncryptPEMBlock is deprecated, but it replacement requires additional coding and changes in the encryption algorithm.
	// given all the tls tests are skipped, @egorikas didn't feel confident enough to fix the code.
	// so, the lint warning is ignored for now, potentially the tests will be recovered, then the code should be fixed.
	encrypted, err := x509.EncryptPEMBlock(rand.Reader, "RSA PRIVATE KEY", x509.MarshalPKCS1PrivateKey(priv), secret, x509.PEMCipherAES256) //nolint:staticcheck
	require.NoError(err)
	return cert.Bytes(), pem.EncodeToMemory(encrypted), secret
}

func genCerts(t *testing.T) (config *TLSConfig, cleanupfunc func()) {
	var cleanup testutil.Cleanup
	defer cleanup.Recover()

	// Server cert, which is also the root CA.
	sCertPEM, sKeyPEM, sSecretBytes := genKeyPair(t, nil, nil, nil)
	sCert, c := testutil.TempFile(sCertPEM)
	cleanup.Add(c)

	// Client cert, signed with root CA.
	cCertPEM, cKeyPEM, cSecretBytes := genKeyPair(t, sCertPEM, sKeyPEM, sSecretBytes)
	cSecret, c := testutil.TempFile(cSecretBytes)
	cleanup.Add(c)
	cCert, c := testutil.TempFile(cCertPEM)
	cleanup.Add(c)
	cKey, c := testutil.TempFile(cKeyPEM)
	cleanup.Add(c)

	config = &TLSConfig{}
	config.Name = "kraken"
	config.CAs = []Secret{{sCert}, {sCert}}
	config.Client.Cert.Path = cCert
	config.Client.Key.Path = cKey
	config.Client.Passphrase.Path = cSecret

	return config, cleanup.Run
}

func startTLSServer(t *testing.T, clientCAs []Secret) (addr string, serverCA Secret, cleanupFunc func()) {
	var cleanup testutil.Cleanup
	defer cleanup.Recover()

	certPEM, keyPEM, passphrase := genKeyPair(t, nil, nil, nil)
	certPath, c := testutil.TempFile(certPEM)
	cleanup.Add(c)
	passphrasePath, c := testutil.TempFile(passphrase)
	cleanup.Add(c)
	keyPath, c := testutil.TempFile(keyPEM)
	cleanup.Add(c)

	require := require.New(t)
	var err error
	keyPEM, err = parseKey(keyPath, passphrasePath)
	require.NoError(err)
	x509cert, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(err)
	caPool, err := createCertPool(clientCAs)
	require.NoError(err)

	config := &tls.Config{
		Certificates: []tls.Certificate{x509cert},
		ServerName:   "kraken",

		// A list if trusted CA to verify certificate from clients.
		// In this test, server is using the root CA as both cert and trusted client CA.
		ClientCAs: caPool,

		// Enforce tls on client.
		ClientAuth: tls.RequireAndVerifyClientCert,
		CipherSuites: []uint16{tls.TLS_RSA_WITH_AES_128_CBC_SHA,
			tls.TLS_RSA_WITH_AES_256_CBC_SHA,
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_CBC_SHA,
			tls.TLS_ECDHE_ECDSA_WITH_AES_256_CBC_SHA,
			tls.TLS_ECDHE_RSA_WITH_AES_128_CBC_SHA,
			tls.TLS_ECDHE_RSA_WITH_AES_256_CBC_SHA,
			tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
			tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
	}

	l, err := tls.Listen("tcp", "127.0.0.1:0", config)
	require.NoError(err)
	r := chi.NewRouter()
	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := fmt.Fprintln(w, "OK")
		require.NoError(err)
	})
	go http.Serve(l, r) //nolint:errcheck
	cleanup.Add(func() {
		require.NoError(l.Close())
	})
	return l.Addr().String(), Secret{certPath}, cleanup.Run
}

func TestTLSClientDisabled(t *testing.T) {
	require := require.New(t)
	c := TLSConfig{}
	c.Client.Disabled = true
	tls, err := c.BuildClient()
	require.NoError(err)
	require.Nil(tls)
}

func TestTLSClientSuccess(t *testing.T) {
	require := require.New(t)
	c, cleanup := genCerts(t)
	defer cleanup()

	addr1, serverCA1, stop := startTLSServer(t, c.CAs)
	defer stop()
	addr2, serverCA2, stop := startTLSServer(t, c.CAs)
	defer stop()

	c.CAs = append(c.CAs, serverCA1, serverCA2)
	tls, err := c.BuildClient()
	require.NoError(err)

	resp, err := Get("https://"+addr1+"/", SendTLS(tls))
	require.NoError(err)
	require.Equal(http.StatusOK, resp.StatusCode)

	resp, err = Get("https://"+addr2+"/", SendTLS(tls))
	require.NoError(err)
	require.Equal(http.StatusOK, resp.StatusCode)
}

func TestTLSClientBadAuth(t *testing.T) {
	require := require.New(t)
	c, cleanup := genCerts(t)
	defer cleanup()

	addr, _, stop := startTLSServer(t, c.CAs)
	defer stop()

	badConfig := &TLSConfig{}
	badtls, err := badConfig.BuildClient()
	require.NoError(err)

	_, err = Get("https://"+addr+"/", SendTLS(badtls), DisableHTTPFallback())
	require.True(IsNetworkError(err))
}

func TestTLSClientFallback(t *testing.T) {
	require := require.New(t)
	c := &TLSConfig{}
	tls, err := c.BuildClient()
	require.NoError(err)

	r := chi.NewRouter()
	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, err := fmt.Fprintln(w, "OK")
		require.NoError(err)
	})
	addr, stop := testutil.StartServer(r)
	defer stop()

	resp, err := Get("https://"+addr+"/", SendTLS(tls), EnableHTTPFallback())
	require.NoError(err)
	require.Equal(http.StatusOK, resp.StatusCode)
}

func TestTLSClientFallbackError(t *testing.T) {
	require := require.New(t)

	c := &TLSConfig{}
	tls, err := c.BuildClient()
	require.NoError(err)

	_, err = Get("https://some-non-existent-addr/", SendTLS(tls), EnableHTTPFallback())
	require.Error(err)
	require.ErrorContains(err, "failed to fallback https to http")
}

func TestTLSTransportConnectionReuse(t *testing.T) {
	tests := []struct {
		desc      string
		option    func(*tls.Config) SendOption
		wantConns int32
	}{
		{"SendTLS opens a connection per request", SendTLS, 3},
		{"NewSendTLSTransport reuses a connection", NewSendTLSTransport, 1},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			require := require.New(t)

			addr, config, conns, stop := testutil.StartTLSServer(okHandler(t))
			defer stop()

			opt := tt.option(config)
			for i := 0; i < 3; i++ {
				resp, err := Get("https://"+addr, opt)
				require.NoError(err)
				_, err = io.Copy(io.Discard, resp.Body)
				require.NoError(err)
				require.NoError(resp.Body.Close())
			}
			require.Equal(tt.wantConns, conns.Load())
		})
	}
}

func TestTLSSessionResumption(t *testing.T) {
	tests := []struct {
		desc        string
		option      func(*tls.Config) SendOption
		wantResumed bool
	}{
		{"SendTLS does a full handshake per connection", SendTLS, false},
		{"NewSendTLSTransport resumes sessions", NewSendTLSTransport, true},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			require := require.New(t)

			var resumed atomic.Bool
			addr, config, conns, stop := testutil.StartTLSServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Connection", "close")
					resumed.Store(r.TLS.DidResume)
				}))
			defer stop()

			opt := tt.option(config)
			for i := 0; i < 2; i++ {
				require.NoError(DiscardBody(Get("https://"+addr, opt)))
			}
			require.Equal(int32(2), conns.Load())
			require.Equal(tt.wantResumed, resumed.Load())
			require.Nil(config.ClientSessionCache)
		})
	}
}

func okHandler(t *testing.T) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		_, err := fmt.Fprintln(w, "OK")
		require.NoError(t, err)
	}
}

func TestStartCertExpiryMonitor(t *testing.T) {
	t.Run("expiration date emitted correctly", func(t *testing.T) {
		require := require.New(t)

		dir := t.TempDir()
		writeFile := func(name string, data []byte) string {
			path := filepath.Join(dir, name)
			require.NoError(os.WriteFile(path, data, 0o600))
			return path
		}

		serverCertPEM, serverKeyPEM, serverSecret := genKeyPair(t, nil, nil, nil)
		config := &TLSConfig{}
		config.Server.Cert.Path = writeFile("server.crt", serverCertPEM)
		config.Server.Key.Path = writeFile("server.key", serverKeyPEM)
		config.Server.Passphrase.Path = writeFile("server.passphrase", serverSecret)

		clientCertPEM, clientKeyPEM, clientSecret := genKeyPair(t, nil, nil, nil)
		config.Client.Cert.Path = writeFile("client.crt", clientCertPEM)
		config.Client.Key.Path = writeFile("client.key", clientKeyPEM)
		config.Client.Passphrase.Path = writeFile("client.passphrase", clientSecret)

		// genKeyPair issues certs which expire in 180 days.
		stats := tally.NewTestScope("", nil)
		populatedCloser := MonitorCertExpiration(config, stats)
		defer func() { require.NoError(populatedCloser.Close()) }()

		gauges := stats.Snapshot().Gauges()

		serverGauge, ok := gauges["tls_cert_expiry_days+cert=server"]
		require.True(ok)
		require.InDelta(180, serverGauge.Value(), 0.01)

		clientGauge, ok := gauges["tls_cert_expiry_days+cert=client"]
		require.True(ok)
		require.InDelta(180, clientGauge.Value(), 0.01)
	})

	t.Run("metric is not emitted as 0 on empty cert, avoiding a false alarm", func(t *testing.T) {
		require := require.New(t)
		emptyStats := tally.NewTestScope("", nil)
		emptyCloser := MonitorCertExpiration(&TLSConfig{}, emptyStats)
		defer func() { require.NoError(emptyCloser.Close()) }()

		emptyGauges := emptyStats.Snapshot().Gauges()
		_, ok := emptyGauges["tls_cert_expiry_days+cert=server"]
		require.False(ok)
		_, ok = emptyGauges["tls_cert_expiry_days+cert=client"]
		require.False(ok)
	})
}
