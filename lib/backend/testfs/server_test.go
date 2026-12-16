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
package testfs

import (
	"bytes"
	"testing"

	"github.com/uber-go/tally"
	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/backend/backendtest"
	"github.com/uber/kraken/lib/backend/namepath"
	"github.com/uber/kraken/utils/closers"
	"github.com/uber/kraken/utils/testutil"

	"github.com/stretchr/testify/require"
)

func newServerClient(t *testing.T, config Config) *Client {
	t.Helper()
	s := NewServer()
	t.Cleanup(s.Cleanup)

	addr, stop := testutil.StartServer(s.Handler())
	t.Cleanup(stop)
	config.Addr = addr
	c, err := NewClient(config, tally.NoopScope)
	require.NoError(t, err)
	t.Cleanup(func() { closers.Close(c) })
	return c
}

func TestServerBlob(t *testing.T) {
	c := newServerClient(t, Config{NamePath: namepath.Identity})
	backendtest.RunBlobTests(t, c, c.Upload)
}

func TestServerTag(t *testing.T) {
	require := require.New(t)

	c := newServerClient(t, Config{NamePath: namepath.Identity})

	ns := core.NamespaceFixture()
	tag := "repo-bar:latest"
	d := core.DigestFixture().String()

	require.NoError(c.Upload(ns, tag, bytes.NewBufferString(d)))

	var b bytes.Buffer
	require.NoError(c.Download(ns, tag, &b))
	require.Equal(d, b.String())
}

func TestServerList(t *testing.T) {
	tests := []struct {
		desc     string
		prefix   string
		expected []string
	}{
		{"root", "", []string{"a/b/c.txt", "a/b/d.txt", "x/y/z.txt"}},
		{"dir", "a", []string{"a/b/c.txt", "a/b/d.txt"}},
		{"file", "a/b/c.txt", nil},
	}
	for _, test := range tests {
		t.Run(test.desc, func(t *testing.T) {
			require := require.New(t)

			ns := core.NamespaceFixture()
			c := newServerClient(t, Config{Root: "root", NamePath: namepath.Identity})

			require.NoError(c.Upload(ns, "a/b/c.txt", bytes.NewBufferString("foo")))
			require.NoError(c.Upload(ns, "a/b/d.txt", bytes.NewBufferString("bar")))
			require.NoError(c.Upload(ns, "x/y/z.txt", bytes.NewBufferString("baz")))

			result, err := c.List(test.prefix)
			require.NoError(err)
			require.ElementsMatch(test.expected, result.Names)
		})
	}
}

func TestDockerTagList(t *testing.T) {
	c := newServerClient(t, Config{Root: "tags", NamePath: namepath.DockerTag})
	backendtest.RunTagTests(t, c, c.Upload)
}
