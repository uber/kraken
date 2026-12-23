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
package tagclient

import (
	"crypto/tls"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/uber/kraken/lib/healthcheck"
	"github.com/uber/kraken/lib/hostlist"
	"github.com/uber/kraken/utils/testutil"
)

func TestClientsReuseTLSConnection(t *testing.T) {
	tests := []struct {
		desc   string
		client func(addr string, config *tls.Config) func() Client
	}{
		{"provider", func(addr string, config *tls.Config) func() Client {
			p := NewProvider(config)
			return func() Client { return p.Provide(addr) }
		}},
		{"cluster client", func(addr string, config *tls.Config) func() Client {
			c := NewClusterClient(healthcheck.NoopFailed(hostlist.Fixture(addr)), config)
			return func() Client { return c }
		}},
	}
	for _, tt := range tests {
		t.Run(tt.desc, func(t *testing.T) {
			require := require.New(t)

			addr, config, conns, stop := testutil.StartTLSServer(http.HandlerFunc(
				func(w http.ResponseWriter, r *http.Request) {
					_, err := fmt.Fprintln(w, "OK")
					require.NoError(err)
				}))
			defer stop()

			client := tt.client(addr, config)
			for i := 0; i < 3; i++ {
				require.NoError(client().CheckReadiness())
			}
			require.Equal(int32(1), conns.Load())
		})
	}
}
