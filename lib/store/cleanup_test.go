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
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/store/base"
	"github.com/uber/kraken/lib/store/metadata"
	"github.com/uber/kraken/utils/diskspaceutil"
	"github.com/uber/kraken/utils/testutil"

	"github.com/andres-erbsen/clock"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"gopkg.in/yaml.v2"
)

func fileOpFixture(clk clock.Clock) (base.FileState, base.FileOp, func()) {
	var cleanup testutil.Cleanup
	defer cleanup.Recover()

	dir, err := os.MkdirTemp("/tmp", "cleanup_test")
	if err != nil {
		panic(err)
	}
	cleanup.Add(func() {
		if err := os.RemoveAll(dir); err != nil {
			panic(err)
		}
	})

	state := base.NewFileState(dir)

	store := base.NewLocalFileStore(clk)

	return state, store.NewFileOp().AcceptState(state), cleanup.Run
}

func TestCleanupManagerAddJob(t *testing.T) {
	require := require.New(t)

	clk := clock.New()

	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()

	state, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	config := CleanupConfig{
		Interval: time.Second,
		TTI:      time.Second,
	}
	m.addJob("test_cleanup", config, op)

	name := "test_file"

	require.NoError(op.CreateFile(name, state, 0))

	time.Sleep(2 * time.Second)

	_, err := op.GetFileStat(name)
	require.True(os.IsNotExist(err))
}

func TestCleanupManagerDeleteIdleFiles(t *testing.T) {
	require := require.New(t)

	clk := clock.NewMock()
	clk.Set(time.Now())
	config := CleanupConfig{
		TTI: 6 * time.Hour,
		TTL: 24 * time.Hour,
	}

	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()

	state, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	var names []string
	for i := 0; i < 100; i++ {
		names = append(names, core.DigestFixture().Hex())
	}

	idle := names[:50]
	for _, name := range idle {
		require.NoError(op.CreateFile(name, state, 0))
	}

	clk.Add(config.TTI + 1)

	active := names[50:]
	for _, name := range active {
		require.NoError(op.CreateFile(name, state, 0))
	}

	_, err := m.cleanup(op, config, nil)
	require.NoError(err)

	for _, name := range idle {
		_, err := op.GetFileStat(name)
		require.True(os.IsNotExist(err))
	}
	for _, name := range active {
		_, err := op.GetFileStat(name)
		require.NoError(err)
	}
}

func TestCleanupManagerDeleteExpiredFiles(t *testing.T) {
	require := require.New(t)

	clk := clock.NewMock()
	clk.Set(time.Now())
	config := CleanupConfig{
		TTI: 6 * time.Hour,
		TTL: 24 * time.Hour,
	}

	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()

	state, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	var names []string
	for i := 0; i < 10; i++ {
		names = append(names, core.DigestFixture().Hex())
	}
	for _, name := range names {
		require.NoError(op.CreateFile(name, state, 0))
	}

	_, err := m.cleanup(op, config, nil)
	require.NoError(err)

	for _, name := range names {
		_, err := op.GetFileStat(name)
		require.NoError(err)
	}

	clk.Add(config.TTL + 1)

	_, err = m.cleanup(op, config, nil)
	require.NoError(err)

	for _, name := range names {
		_, err := op.GetFileStat(name)
		require.True(os.IsNotExist(err))
	}
}

func TestCleanupManagerSkipsPersistedFiles(t *testing.T) {
	require := require.New(t)

	clk := clock.NewMock()
	clk.Set(time.Now())

	config := CleanupConfig{
		TTI: 48 * time.Hour,
		TTL: 24 * time.Hour,
	}

	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()

	state, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	var names []string
	for i := 0; i < 100; i++ {
		names = append(names, core.DigestFixture().Hex())
	}

	idle := names[:50]
	for _, name := range idle {
		require.NoError(op.CreateFile(name, state, 0))
	}

	persisted := names[50:]
	for _, name := range persisted {
		require.NoError(op.CreateFile(name, state, 0))
		_, err := op.SetFileMetadata(name, metadata.NewPersist(true))
		require.NoError(err)
	}

	clk.Add(config.TTI + 1)

	_, err := m.cleanup(op, config, nil)
	require.NoError(err)

	for _, name := range idle {
		_, err := op.GetFileStat(name)
		require.True(os.IsNotExist(err))
	}
	for _, name := range persisted {
		_, err := op.GetFileStat(name)
		require.NoError(err)
	}
}

func TestCleanupManageDiskUsage(t *testing.T) {
	require := require.New(t)

	clk := clock.New()

	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()

	state, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	for i := 0; i < 100; i++ {
		require.NoError(op.CreateFile(core.DigestFixture().Hex(), state, 5))
	}

	config := CleanupConfig{
		TTI: 1 * time.Hour,
		TTL: 1 * time.Hour,
	}
	usage, err := m.cleanup(op, config, nil)
	require.NoError(err)
	require.Equal(int64(500), usage)
}

func TestCleanupManagerAggressive(t *testing.T) {
	require := require.New(t)

	config := CleanupConfig{
		AggressiveThreshold: 80,
		TTL:                 10 * time.Second,
		AggressiveTTL:       5 * time.Second,
	}

	clk := clock.NewMock()
	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()

	_, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	require.True(m.shouldAggro(op, config, func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{Util: 90}, nil
	}))

	require.Equal(false, m.shouldAggro(op, config, func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{Util: 60}, nil
	}))

	require.Equal(false, m.shouldAggro(op, config, func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{}, errors.New("fake error")
	}))
}

func TestCustomPolicyBasedCleanup(t *testing.T) {
	const (
		numFiles  = 20
		fileSize  = 10
		diskTotal = 1000
	)
	config := CleanupConfig{AggressiveLowerThreshold: 40}
	byName := func(a, b fInfo) int { return strings.Compare(a.name, b.name) }

	for name, tt := range map[string]struct {
		giveUsedBytes     uint64
		giveReservedBytes uint64
		wantDeleted       int
	}{
		"deletes the excess over the lower threshold": {
			giveUsedBytes: 500, // 50%
			wantDeleted:   10,
		},
		"deletes nothing when used bytes are below the lower threshold": {
			giveUsedBytes: 300, // 30%
			wantDeleted:   0,
		},
		"excludes reserved bytes from the lower threshold": {
			giveUsedBytes:     500,
			giveReservedBytes: 100, // usable is 900, so the 40% target is 360.
			wantDeleted:       14,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)

			clk := clock.NewMock()
			m := newCleanupManager(clk, tally.NoopScope)
			defer m.stop()

			state, op, cleanup := fileOpFixture(clk)
			defer cleanup()

			var names []string
			for range numFiles {
				name := core.DigestFixture().Hex()
				require.NoError(op.CreateFile(name, state, fileSize))
				names = append(names, name)
			}
			slices.Sort(names)

			usage, err := m.customPolicyBasedCleanup(
				op, config, byName, func() (diskspaceutil.UsageInfo, error) {
					return diskspaceutil.UsageInfo{
						TotalBytes: diskTotal,
						UsedBytes:  tt.giveUsedBytes,
						FreeBytes:  diskTotal - tt.giveUsedBytes - tt.giveReservedBytes,
					}, nil
				})
			require.NoError(err)
			require.Equal(int64(numFiles*fileSize), usage)

			for i, name := range names {
				_, err := op.GetFileStat(name)
				if i < tt.wantDeleted {
					require.True(os.IsNotExist(err))
				} else {
					require.NoError(err)
				}
			}
		})
	}
}

func TestTTLBasedCleanupLowerThreshold(t *testing.T) {
	const (
		numFiles       = 20
		fileSize       = 10
		diskTotalBytes = 1000
		ttl            = time.Hour
	)

	for name, tt := range map[string]struct {
		giveLowerThreshold int
		giveDiskUsedBytes  uint64
		giveReservedBytes  uint64
		giveDiskUsageErr   error
		wantDeleted        int
	}{
		"no lower threshold deletes all expired files": {
			giveLowerThreshold: 0,
			giveDiskUsedBytes:  500, // 50%
			wantDeleted:        20,
		},
		"stops deleting at the lower threshold": {
			giveLowerThreshold: 40,
			giveDiskUsedBytes:  500, // 50%
			wantDeleted:        10,
		},
		"deletes nothing when disk usage is below the lower threshold": {
			giveLowerThreshold: 40,
			giveDiskUsedBytes:  300, // 30%
			wantDeleted:        0,
		},
		"excludes reserved bytes from the lower threshold": {
			giveLowerThreshold: 40,
			giveDiskUsedBytes:  500,
			giveReservedBytes:  100, // usable is 900, so the 40% target is 360.
			wantDeleted:        14,
		},
		"ignores the lower threshold when disk usage is unavailable": {
			giveLowerThreshold: 40,
			giveDiskUsageErr:   errors.New("fake error"),
			wantDeleted:        20,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)

			clk := clock.NewMock()
			clk.Set(time.Now())
			m := newCleanupManager(clk, tally.NoopScope)
			defer m.stop()

			state, op, cleanup := fileOpFixture(clk)
			defer cleanup()

			for range numFiles {
				name := core.DigestFixture().Hex()
				require.NoError(op.CreateFile(name, state, fileSize))
			}
			clk.Add(ttl + 1)

			scanned, err := m.ttlBasedCleanup(
				op, ttl, ttl, tt.giveLowerThreshold,
				func() (diskspaceutil.UsageInfo, error) {
					return diskspaceutil.UsageInfo{
						TotalBytes: diskTotalBytes,
						UsedBytes:  tt.giveDiskUsedBytes,
						FreeBytes:  diskTotalBytes - tt.giveDiskUsedBytes - tt.giveReservedBytes,
					}, tt.giveDiskUsageErr
				})
			require.NoError(err)
			require.Equal(int64(numFiles*fileSize), scanned)

			names, err := op.ListNames()
			require.NoError(err)
			require.Len(names, numFiles-tt.wantDeleted)
		})
	}
}

func TestCachedInAgentPolicy(t *testing.T) {
	now := time.Now()
	for name, tt := range map[string]struct {
		left    fInfo
		right   fInfo
		wantRes int
	}{
		"left downloaded by consumer, right is not": {
			left: fInfo{
				downloadTime: now.Add(-1 * time.Minute),
				accessTime:   now,
			},
			right: fInfo{
				downloadTime: now,
				accessTime:   now.Add(time.Second / 10),
			},
			wantRes: -1,
		},
		"left for sure in agent, right is not": {
			left: fInfo{
				downloadTime: now.Add(-46 * time.Minute),
				accessTime:   now,
			},
			right: fInfo{
				downloadTime: now.Add(-44 * time.Minute),
				accessTime:   now,
			},
			wantRes: -1,
		},
		"no heuristic worked out, LRU policy used, right is more recently used": {
			left: fInfo{
				downloadTime: now.Add(-10 * time.Minute),
				accessTime:   now.Add(-1 * time.Minute),
			},
			right: fInfo{
				downloadTime: now.Add(-10 * time.Minute),
				accessTime:   now,
			},
			wantRes: int(-1 * time.Minute),
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			require.Equal(tt.wantRes, cachedInAgentPolicy(tt.left, tt.right))
			require.Equal(-tt.wantRes, cachedInAgentPolicy(tt.right, tt.left))
		})
	}
}

func TestCleanupConfigUnmarshalYAML(t *testing.T) {
	for name, tt := range map[string]struct {
		giveYAML string
		want     CleanupConfig
	}{
		"reads aggressive_ttl": {
			giveYAML: "aggressive_ttl: 5m",
			want:     CleanupConfig{AggressiveTTL: 5 * time.Minute},
		},
		"reads the deprecated misspelled aggressive_ttL": {
			giveYAML: "aggressive_ttL: 5m",
			want:     CleanupConfig{AggressiveTTL: 5 * time.Minute},
		},
		"prefers aggressive_ttl over the deprecated key": {
			giveYAML: "aggressive_ttl: 5m\naggressive_ttL: 1h",
			want:     CleanupConfig{AggressiveTTL: 5 * time.Minute},
		},
		"leaves the other cleanup settings alone": {
			giveYAML: "interval: 1m\ntti: 1h\nttl: 2h\naggressive_threshold: 80\n" +
				"aggressive_ttl: 5m\naggressive_lower_threshold: 60",
			want: CleanupConfig{
				Interval:                 time.Minute,
				TTI:                      time.Hour,
				TTL:                      2 * time.Hour,
				AggressiveThreshold:      80,
				AggressiveTTL:            5 * time.Minute,
				AggressiveLowerThreshold: 60,
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var got CleanupConfig
			require.NoError(t, yaml.Unmarshal([]byte(tt.giveYAML), &got))
			require.Equal(t, tt.want, got)
		})
	}
}

func TestCleanupConfigUnmarshalYAMLKeepsExistingValues(t *testing.T) {
	// configutil.Load unmarshals each extended config into the same value, so
	// keys absent from a cleanup block must not reset inherited settings.
	got := CleanupConfig{TTI: time.Hour, AggressiveThreshold: 80}

	require.NoError(t, yaml.Unmarshal([]byte("aggressive_ttl: 5m"), &got))
	require.Equal(t, 5*time.Minute, got.AggressiveTTL)
	require.Equal(t, time.Hour, got.TTI)
	require.Equal(t, 80, got.AggressiveThreshold)
}

func TestCAStoreConfigUnmarshalCacheCleanup(t *testing.T) {
	const config = `
upload_dir: /tmp/upload
cache_dir: /tmp/cache
cache_cleanup:
  aggressive_threshold: 80
  aggressive_ttl: 10m
`
	var got CAStoreConfig
	require.NoError(t, yaml.Unmarshal([]byte(config), &got))
	require.Equal(t, 80, got.CacheCleanup.AggressiveThreshold)
	require.Equal(t, 10*time.Minute, got.CacheCleanup.AggressiveTTL)
}
