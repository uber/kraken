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
package announceclient

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/hashring"
	"github.com/uber/kraken/lib/hostlist"
	"github.com/uber/kraken/utils/testutil"
)

func TestAnnounceReusesTLSConnection(t *testing.T) {
	require := require.New(t)

	addr, config, conns, stop := testutil.StartTLSServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			require.NoError(json.NewEncoder(w).Encode(Response{}))
		}))
	defer stop()

	ring := hashring.NoopPassiveRing(hostlist.Fixture(addr))
	c := New(core.PeerContextFixture(), ring, config)
	for i := 0; i < 3; i++ {
		_, _, err := c.Announce(core.DigestFixture(), core.InfoHashFixture(), false, V2)
		require.NoError(err)
	}
	require.Equal(int32(1), conns.Load())
}
