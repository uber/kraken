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
	"fmt"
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

// mockClockFixture returns a mock clock set to the whole second nearest to
// the wall clock.
//
// Use it in tests that create files and depend on cachedInAgentPolicy. The
// policy compares the last access time of a file with its mtime. The access
// time comes from the store clock and is stored in whole seconds. The mtime
// comes from the wall clock. A mock clock set to time.Now() can put the two
// more than 1s apart for a file that was never read, and the policy then
// sees that file as downloaded by a consumer. The nearest whole second keeps
// the two approximately 0.5s apart at most.
func mockClockFixture() *clock.Mock {
	clk := clock.NewMock()
	clk.Set(time.Now().Round(time.Second))
	return clk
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
	m.addJob("test_cleanup", config, op, nil /* policy */)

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

	m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{Util: 90}, nil
	}
	require.True(m.shouldAggro(op, config))

	m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{Util: 60}, nil
	}
	require.Equal(false, m.shouldAggro(op, config))

	m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{}, errors.New("fake error")
	}
	require.Equal(false, m.shouldAggro(op, config))
}

func notReachedCount(scope tally.TestScope) int64 {
	const key = "aggro_gc_lower_threshold_not_reached+module=storecleanup"
	if c, ok := scope.Snapshot().Counters()[key]; ok {
		return c.Value()
	}
	return 0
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
		giveUsedBytes       uint64
		giveReservedBytes   uint64
		wantDeleted         int
		wantNotReachedCount int64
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
		"emits the lower threshold not reached metric when deleting every file is not enough": {
			giveUsedBytes:       900, // 90%
			wantDeleted:         numFiles,
			wantNotReachedCount: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)

			clk := clock.NewMock()
			scope := tally.NewTestScope("", nil)
			m := newCleanupManager(clk, scope)
			defer m.stop()
			m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
				return diskspaceutil.UsageInfo{
					TotalBytes: diskTotal,
					UsedBytes:  tt.giveUsedBytes,
					FreeBytes:  diskTotal - tt.giveUsedBytes - tt.giveReservedBytes,
				}, nil
			}

			state, op, cleanup := fileOpFixture(clk)
			defer cleanup()

			var names []string
			for range numFiles {
				name := core.DigestFixture().Hex()
				require.NoError(op.CreateFile(name, state, fileSize))
				names = append(names, name)
			}
			slices.Sort(names)

			usage, err := m.customPolicyBasedCleanup(op, config, byName)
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
			require.Equal(tt.wantNotReachedCount, notReachedCount(scope))
		})
	}
}

func TestCustomPolicyBasedCleanupLRUEvictsLeastRecentlyAccessed(t *testing.T) {
	require := require.New(t)

	const (
		numFiles  = 20
		fileSize  = 10
		diskTotal = 1000
	)
	config := CleanupConfig{AggressiveLowerThreshold: 40}

	clk := clock.NewMock()
	clk.Set(time.Now())
	m := newCleanupManager(clk, tally.NoopScope)
	defer m.stop()
	m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
		return diskspaceutil.UsageInfo{
			TotalBytes: diskTotal,
			UsedBytes:  500,
			FreeBytes:  diskTotal - 500,
		}, nil
	}

	state, op, cleanup := fileOpFixture(clk)
	defer cleanup()

	var names []string
	for range numFiles {
		name := core.DigestFixture().Hex()
		require.NoError(op.CreateFile(name, state, fileSize))
		names = append(names, name)
		clk.Add(time.Second)
	}

	// Reading the oldest file long after it was created makes it the most
	// recently accessed.
	clk.Add(10 * time.Minute)
	r, err := op.GetFileReader(names[0], 0)
	require.NoError(err)
	require.NoError(r.Close())

	_, err = m.customPolicyBasedCleanup(op, config, lruPolicy)
	require.NoError(err)

	// Used bytes are 50% of the disk and the lower threshold is 40%, so 100
	// bytes must be freed. At 10 bytes per file, that is the 10 least recently
	// accessed files, which skips the file that was read.
	_, err = op.GetFileStat(names[0])
	require.NoError(err)
	for _, name := range names[1:11] {
		_, err := op.GetFileStat(name)
		require.True(os.IsNotExist(err))
	}
	for _, name := range names[11:] {
		_, err := op.GetFileStat(name)
		require.NoError(err)
	}
}

func TestCustomPolicyBasedCleanupAggressiveMinIdle(t *testing.T) {
	const (
		numOld    = 10
		numRecent = 10
		fileSize  = 10
		diskTotal = 1000
	)

	for name, tt := range map[string]struct {
		giveMinIdle         time.Duration
		giveUsedBytes       uint64
		wantDeleted         int
		wantNotReachedCount int64
	}{
		"no minimum idle deletes recent files too": {
			giveMinIdle:         0,
			giveUsedBytes:       900, // 90%, 500 bytes to free but only 200 exist.
			wantDeleted:         numOld + numRecent,
			wantNotReachedCount: 1, // All files are gone and the lower threshold is still not reached.
		},
		"keeps recent files and counts the lower threshold as not reached": {
			giveMinIdle:         30 * time.Minute,
			giveUsedBytes:       900, // 90%
			wantDeleted:         numOld,
			wantNotReachedCount: 1,
		},
		"stops at the lower threshold before reaching recent files": {
			giveMinIdle:   30 * time.Minute,
			giveUsedBytes: 450, // 45%, 50 bytes to free.
			wantDeleted:   5,
		},
		"deletes nothing when used bytes are below the lower threshold": {
			giveMinIdle:   30 * time.Minute,
			giveUsedBytes: 300, // 30%
			wantDeleted:   0,
		},
		"keeps everything when all files are recent": {
			giveMinIdle:         2 * time.Hour,
			giveUsedBytes:       900, // 90%
			wantDeleted:         0,
			wantNotReachedCount: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)

			clk := clock.NewMock()
			clk.Set(time.Now())
			scope := tally.NewTestScope("", nil)
			m := newCleanupManager(clk, scope)
			defer m.stop()
			m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
				return diskspaceutil.UsageInfo{
					TotalBytes: diskTotal,
					UsedBytes:  tt.giveUsedBytes,
					FreeBytes:  diskTotal - tt.giveUsedBytes,
				}, nil
			}

			state, op, cleanup := fileOpFixture(clk)
			defer cleanup()

			// Old files are created first, so they are also accessed first.
			var names []string
			create := func(n int) {
				for range n {
					name := core.DigestFixture().Hex()
					require.NoError(op.CreateFile(name, state, fileSize))
					names = append(names, name)
					clk.Add(time.Second)
				}
			}
			create(numOld)
			clk.Add(time.Hour)
			create(numRecent)

			config := CleanupConfig{
				AggressiveLowerThreshold: 40,
				AggressiveMinIdle:        tt.giveMinIdle,
			}
			_, err := m.customPolicyBasedCleanup(op, config, lruPolicy)
			require.NoError(err)

			for i, name := range names {
				_, err := op.GetFileStat(name)
				if i < tt.wantDeleted {
					require.True(os.IsNotExist(err))
				} else {
					require.NoError(err)
				}
			}
			require.Equal(tt.wantNotReachedCount, notReachedCount(scope))
		})
	}
}

func TestLRUPolicy(t *testing.T) {
	now := time.Now()

	for name, tt := range map[string]struct {
		giveLeft  fInfo
		giveRight fInfo
		want      int
	}{
		"left accessed less recently": {
			giveLeft:  fInfo{accessTime: now.Add(-time.Minute)},
			giveRight: fInfo{accessTime: now},
			want:      -1,
		},
		"left accessed more recently": {
			giveLeft:  fInfo{accessTime: now},
			giveRight: fInfo{accessTime: now.Add(-time.Minute)},
			want:      1,
		},
		"accessed and downloaded at the same time": {
			giveLeft:  fInfo{accessTime: now, downloadTime: now},
			giveRight: fInfo{accessTime: now, downloadTime: now},
			want:      0,
		},
		"accessed at the same time, left downloaded earlier": {
			giveLeft: fInfo{
				accessTime:   now,
				downloadTime: now.Add(-2 * time.Hour),
			},
			giveRight: fInfo{
				accessTime:   now,
				downloadTime: now.Add(-time.Hour),
			},
			want: -1,
		},
		"download time does not override access time": {
			giveLeft: fInfo{
				accessTime:   now,
				downloadTime: now.Add(-2 * time.Hour),
			},
			giveRight: fInfo{
				accessTime:   now.Add(-time.Minute),
				downloadTime: now.Add(-time.Hour),
			},
			want: 1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)
			require.Equal(tt.want, lruPolicy(tt.giveLeft, tt.giveRight))
			require.Equal(-tt.want, lruPolicy(tt.giveRight, tt.giveLeft))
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
			m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
				return diskspaceutil.UsageInfo{
					TotalBytes: diskTotalBytes,
					UsedBytes:  tt.giveDiskUsedBytes,
					FreeBytes:  diskTotalBytes - tt.giveDiskUsedBytes - tt.giveReservedBytes,
				}, tt.giveDiskUsageErr
			}

			state, op, cleanup := fileOpFixture(clk)
			defer cleanup()

			for range numFiles {
				name := core.DigestFixture().Hex()
				require.NoError(op.CreateFile(name, state, fileSize))
			}
			clk.Add(ttl + 1)

			scanned, err := m.ttlBasedCleanup(op, ttl, ttl, tt.giveLowerThreshold)
			require.NoError(err)
			require.Equal(int64(numFiles*fileSize), scanned)

			names, err := op.ListNames()
			require.NoError(err)
			require.Len(names, numFiles-tt.wantDeleted)
		})
	}
}

// TestTTLBasedCleanupLowerThresholdCountsOnlyDeletedBytes checks that the lower
// threshold is reached by bytes that were actually deleted, not by every byte
// that was scanned.
//
// Files are named "<index>-<kind>" and are scanned in name order, so the pattern
// of a case is the scan order. The TTL is disabled, so only the mock clock
// decides whether a file is idle. The test does not depend on the wall clock.
func TestTTLBasedCleanupLowerThresholdCountsOnlyDeletedBytes(t *testing.T) {
	const (
		fileSize       = 10
		diskTotalBytes = 1000
		tti            = time.Hour

		// Kinds of files used in the patterns.
		expired   = 'E' // Idle for longer than tti and deletable.
		fresh     = 'F' // Accessed after the clock moved, must be kept.
		persisted = 'P' // Idle for longer than tti, but delete fails with ErrFilePersisted.
	)

	for name, tt := range map[string]struct {
		givePattern        string
		giveDiskUsedBytes  uint64
		giveLowerThreshold int
		// Number of expired files deleted, taken in scan order.
		wantDeleted int
	}{
		"fresh files scanned before the expired ones": {
			givePattern:        strings.Repeat(string(fresh), 10) + strings.Repeat(string(expired), 10),
			giveDiskUsedBytes:  500, // 50%, the 40% target needs 100 bytes freed.
			giveLowerThreshold: 40,
			wantDeleted:        10,
		},
		"fresh files interleaved with expired ones": {
			givePattern:        strings.Repeat(string(fresh)+string(expired), 10),
			giveDiskUsedBytes:  500,
			giveLowerThreshold: 40,
			wantDeleted:        10,
		},
		"stops exactly at the lower threshold": {
			givePattern:        string(fresh) + strings.Repeat(string(expired), 19),
			giveDiskUsedBytes:  500,
			giveLowerThreshold: 40,
			wantDeleted:        10,
		},
		"persisted files do not count as freed": {
			givePattern:        strings.Repeat(string(persisted), 10) + strings.Repeat(string(expired), 10),
			giveDiskUsedBytes:  500,
			giveLowerThreshold: 40,
			wantDeleted:        10,
		},
		"does not wrap around when scanned bytes exceed used bytes": {
			givePattern:        strings.Repeat(string(expired), 20), // 200 bytes scanned.
			giveDiskUsedBytes:  100,                                 // 10%, the 5% target needs 50 bytes freed.
			giveLowerThreshold: 5,
			wantDeleted:        5,
		},
	} {
		t.Run(name, func(t *testing.T) {
			require := require.New(t)

			clk := mockClockFixture()
			m := newCleanupManager(clk, tally.NoopScope)
			defer m.stop()
			m.diskUsage = func() (diskspaceutil.UsageInfo, error) {
				return diskspaceutil.UsageInfo{
					TotalBytes: diskTotalBytes,
					UsedBytes:  tt.giveDiskUsedBytes,
					FreeBytes:  diskTotalBytes - tt.giveDiskUsedBytes,
				}, nil
			}

			state, op, cleanup := fileOpFixture(clk)
			defer cleanup()

			names := make([]string, 0, len(tt.givePattern))
			for i, kind := range tt.givePattern {
				names = append(names, fmt.Sprintf("%02d-%c", i, kind))
			}

			// Files that will be idle are created before the clock moves.
			for i, kind := range tt.givePattern {
				if kind == fresh {
					continue
				}
				require.NoError(op.CreateFile(names[i], state, fileSize))
				if kind == persisted {
					_, err := op.SetFileMetadata(names[i], metadata.NewPersist(true))
					require.NoError(err)
				}
			}
			clk.Add(tti + time.Second)
			for i, kind := range tt.givePattern {
				if kind == fresh {
					require.NoError(op.CreateFile(names[i], state, fileSize))
				}
			}

			// The scan order is the order of the pattern.
			listed, err := op.ListNames()
			require.NoError(err)
			require.Equal(names, listed)

			scanned, err := m.ttlBasedCleanup(op, tti, 0 /* ttl disabled */, tt.giveLowerThreshold)
			require.NoError(err)
			require.Equal(int64(len(tt.givePattern)*fileSize), scanned)

			remaining := tt.wantDeleted
			for i, kind := range tt.givePattern {
				wantGone := kind == expired && remaining > 0
				if wantGone {
					remaining--
				}
				_, err := op.GetFileStat(names[i])
				if wantGone {
					require.True(os.IsNotExist(err), "%s should have been deleted, got err: %v", names[i], err)
				} else {
					require.NoError(err, "%s should have been kept", names[i])
				}
			}
			require.Zero(remaining, "pattern has fewer expired files than wantDeleted")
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
