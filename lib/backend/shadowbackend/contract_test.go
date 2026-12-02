// Copyright (c) 2026 Uber Technologies, Inc.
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

package shadowbackend_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/kraken/lib/backend"
	"github.com/uber/kraken/lib/backend/backendtest"
	"github.com/uber/kraken/lib/backend/namepath"
	"github.com/uber/kraken/lib/backend/shadowbackend"
	"github.com/uber/kraken/lib/backend/testfs"
	"github.com/uber/kraken/utils/testutil"
	"go.uber.org/zap"
)

func startTestFS(t *testing.T, pather string) testfs.Config {
	t.Helper()
	server := testfs.NewServer()
	t.Cleanup(server.Cleanup)
	addr, stop := testutil.StartServer(server.Handler())
	t.Cleanup(stop)
	return testfs.Config{Addr: addr, Root: "contract", NamePath: pather}
}

func newContractClient(t *testing.T, pather string) backend.Client {
	t.Helper()
	factory, err := backend.GetFactory("shadow")
	require.NoError(t, err)
	config := shadowbackend.Config{
		ActiveClientConfig: map[string]interface{}{"testfs": startTestFS(t, pather)},
		ShadowClientConfig: map[string]interface{}{"testfs": startTestFS(t, pather)},
	}
	client, err := factory.Create(
		config, backend.AuthConfig{"testfs": nil}, tally.NoopScope, zap.NewNop().Sugar())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}

func TestBackendContract(t *testing.T) {
	t.Run("blob", func(t *testing.T) {
		client := newContractClient(t, namepath.Identity)
		backendtest.RunBlobTests(t, client, client.Upload)
	})
	t.Run("tags", func(t *testing.T) {
		client := newContractClient(t, namepath.DockerTag)
		backendtest.RunTagTests(t, client, client.Upload)
	})
}
