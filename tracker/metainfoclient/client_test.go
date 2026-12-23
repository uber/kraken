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
package metainfoclient

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/hashring"
	"github.com/uber/kraken/lib/hostlist"
	"github.com/uber/kraken/utils/testutil"
)

func TestDownloadReusesTLSConnection(t *testing.T) {
	require := require.New(t)

	mi := core.MetaInfoFixture()
	b, err := mi.Serialize()
	require.NoError(err)

	addr, config, conns, stop := testutil.StartTLSServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			_, err := w.Write(b)
			require.NoError(err)
		}))
	defer stop()

	c := New(hashring.NoopPassiveRing(hostlist.Fixture(addr)), config)
	for i := 0; i < 3; i++ {
		result, err := c.Download("namespace", mi.Digest())
		require.NoError(err)
		require.Equal(mi.InfoHash(), result.InfoHash())
	}
	require.Equal(int32(1), conns.Load())
}
