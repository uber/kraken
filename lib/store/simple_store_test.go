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
package store

import (
	"bytes"
	"io"
	"os"
	"testing"
	"time"

	"github.com/uber/kraken/core"
	"github.com/uber/kraken/utils/diskspaceutil"

	"github.com/andres-erbsen/clock"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
)

func TestSimpleStoreCreateCacheFile(t *testing.T) {
	require := require.New(t)

	s, cleanup := SimpleStoreFixture()
	defer cleanup()

	tag := core.TagFixture()
	d := core.DigestFixture().String()

	require.NoError(s.CreateCacheFile(tag, bytes.NewBufferString(d)))

	f, err := s.GetCacheFileReader(tag)
	require.NoError(err)
	result, err := io.ReadAll(f)
	require.NoError(err)
	require.Equal(d, string(result))
}

func TestSimpleStoreCacheCleanupUsesCachedInAgentPolicy(t *testing.T) {
	require := require.New(t)

	const (
		fileSize = 100
		interval = time.Hour
	)

	config := SimpleStoreConfig{
		UploadDir: t.TempDir(),
		CacheDir:  t.TempDir(),
		CacheCleanup: CleanupConfig{
			Interval:                 interval,
			AggressiveThreshold:      80,
			AggressiveLowerThreshold: 40,
		},
	}

	clk := clock.NewMock()
	clk.Set(time.Now())
	s, err := newSimpleStore(config, tally.NoopScope, clk)
	require.NoError(err)
	defer s.Close()
	s.cleanup.diskUsage = func() (diskspaceutil.UsageInfo, error) {
		// Used bytes are 50% and the lower threshold is 40%, so exactly one
		// file must be evicted.
		return diskspaceutil.UsageInfo{
			Util:       90,
			TotalBytes: 1000,
			UsedBytes:  500,
			FreeBytes:  500,
		}, nil
	}

	unread := core.DigestFixture().Hex()
	read := core.DigestFixture().Hex()
	for _, name := range []string{unread, read} {
		require.NoError(s.cacheStore.newFileOp().CreateFile(
			name, s.cacheStore.state, fileSize))
	}
	clk.Add(10 * time.Minute)
	r, err := s.GetCacheFileReader(read)
	require.NoError(err)
	require.NoError(r.Close())

	clk.Add(interval)

	gone := func(name string) bool {
		_, err := s.GetCacheFileStat(name)
		return os.IsNotExist(err)
	}
	// Cleanup runs in a background goroutine, so wait for it to evict a file.
	require.Eventually(func() bool { return gone(unread) || gone(read) },
		5*time.Second, 10*time.Millisecond)
	require.True(gone(read))
	require.False(gone(unread))
}
