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
package hostlist

import (
	"testing"

	"github.com/uber/kraken/utils/stringset"

	"github.com/stretchr/testify/require"
)

func TestListResolve(t *testing.T) {
	require := require.New(t)

	addrs := []string{"a:80", "b:80", "c:80"}

	l, err := New(Config{Static: addrs})
	require.NoError(err)

	require.ElementsMatch(addrs, l.Resolve().ToSlice())
}

func TestAttachPortIfMissing(t *testing.T) {
	addrs, err := attachPortIfMissing(stringset.New("x", "y:5", "z"), 7)
	require.NoError(t, err)
	require.Equal(t, stringset.New("x:7", "y:5", "z:7"), addrs)
}

func TestAttachPortIfMissingIPv6(t *testing.T) {
	names := stringset.New("::1", "fdc4:f303:9324::254", "[2001:db8::1]", "[2001:db8::2]:5")
	addrs, err := attachPortIfMissing(names, 7)
	require.NoError(t, err)
	require.Equal(t, stringset.New(
		"[::1]:7", "[fdc4:f303:9324::254]:7", "[2001:db8::1]:7", "[2001:db8::2]:5"), addrs)
}

func TestAttachPortIfMissingError(t *testing.T) {
	for _, name := range []string{"a:b:c", "x:5:6", "[a:b:c]"} {
		t.Run(name, func(t *testing.T) {
			_, err := attachPortIfMissing(stringset.New(name), 7)
			require.Error(t, err)
		})
	}
}

func TestInvalidConfig(t *testing.T) {
	tests := []struct {
		desc   string
		config Config
	}{
		{"dns missing port", Config{DNS: "some-dns"}},
		{"static missing port", Config{Static: []string{"a:80", "b"}}},
	}
	for _, test := range tests {
		t.Run(test.desc, func(t *testing.T) {
			_, err := New(test.config)
			require.Error(t, err)
		})
	}
}

func TestStripLocalRemovesLocalIP(t *testing.T) {
	require := require.New(t)

	l, err := New(Config{Static: []string{"127.0.0.1:80", "127.0.0.1:81", "a:80"}})
	require.NoError(err)

	stripped, err := StripLocal(l, 80)
	require.NoError(err)

	require.ElementsMatch([]string{"127.0.0.1:81", "a:80"}, stripped.Resolve().ToSlice())
}

func TestStripLocalRemovesLocalIPv6(t *testing.T) {
	require := require.New(t)

	names, err := getLocalNames()
	require.NoError(err)
	if !names.Has("::1") {
		t.Skip("no IPv6 loopback address on this machine")
	}

	l, err := New(Config{Static: []string{"[::1]:80", "[::1]:81", "a:80"}})
	require.NoError(err)

	stripped, err := StripLocal(l, 80)
	require.NoError(err)

	require.ElementsMatch([]string{"[::1]:81", "a:80"}, stripped.Resolve().ToSlice())
}
