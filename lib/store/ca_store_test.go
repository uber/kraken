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
	"fmt"
	"io"
	"math"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/andres-erbsen/clock"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/store/base"
	"github.com/uber/kraken/lib/store/metadata"
	"github.com/uber/kraken/utils/cache"
	"github.com/uber/kraken/utils/closers"
	"github.com/uber/kraken/utils/diskspaceutil"
	"github.com/uber/kraken/utils/testutil"
)

// _shardsPerPlacement is the number of shard symlinks a CAStore spreads over
// its volumes when it initialises.
const _shardsPerPlacement = 256

// _placements is how many times TestCAStoreInitVolumes repeats the placement.
//
// A single placement is a poor sample. Shards are placed by hashing the volume
// paths, the paths are random temp directories, so one placement centres on an
// even third (85.3 of 256) with a standard deviation of 7.5. A bound loose
// enough to survive that variance is also too loose to notice a partly starved
// volume. Summing repeated placements shrinks the spread relative to the
// signal, because the spread grows only with the square root of the count, so
// one bound can be both quiet and strict.
const _placements = 10

func TestCAStoreInitVolumes(t *testing.T) {
	require := require.New(t)

	var totals [3]int
	for i := 0; i < _placements; i++ {
		counts := placeShardsOverThreeVolumes(t)
		require.Equal(_shardsPerPlacement, counts[0]+counts[1]+counts[2])
		for v, n := range counts {
			totals[v] += n
		}
	}

	total := _placements * _shardsPerPlacement
	require.Equal(total, totals[0]+totals[1]+totals[2])

	// Fail any volume holding less than the even share minus 5.5 standard
	// deviations. At 10 placements that bound is 722 of 2560. A correct store
	// trips it with probability 4e-08, while a volume pinned to a 25% share is
	// caught with probability 0.9999.
	const evenShare = 1.0 / 3.0
	mean := evenShare * float64(total)
	sd := math.Sqrt(float64(total) * evenShare * (1 - evenShare))
	minPerVolume := mean - 5.5*sd

	for v, n := range totals {
		require.Greater(float64(n), minPerVolume,
			"volume %d holds only %d of %d shards over %d placements",
			v+1, n, total, _placements)
	}
}

// placeShardsOverThreeVolumes builds a CAStore across three equally weighted
// volumes and reports how many shard symlinks landed on each. Every call uses
// fresh volume paths, so successive calls are independent samples.
func placeShardsOverThreeVolumes(t *testing.T) [3]int {
	t.Helper()
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	var volumes [3]string
	defer func() {
		for _, volume := range volumes {
			if volume != "" {
				require.NoError(os.RemoveAll(volume))
			}
		}
	}()
	for i := range volumes {
		volume, err := os.MkdirTemp("/tmp", "volume")
		require.NoError(err)
		volumes[i] = volume
	}

	config.Volumes = []Volume{
		{Location: volumes[0], Weight: 100},
		{Location: volumes[1], Weight: 100},
		{Location: volumes[2], Weight: 100},
	}

	_, err := NewCAStore(config, tally.NoopScope)
	require.NoError(err)

	var counts [3]int
	for i, volume := range volumes {
		files, err := os.ReadDir(path.Join(volume, path.Base(config.CacheDir)))
		require.NoError(err)
		counts[i] = len(files)
	}
	return counts
}

func TestCAStoreInitVolumesAfterChangingVolumes(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	volume1, err := os.MkdirTemp("/tmp", "volume")
	require.NoError(err)
	t.Cleanup(func() {
		require.NoError(os.RemoveAll(volume1))
	})

	volume2, err := os.MkdirTemp("/tmp", "volume")
	require.NoError(err)
	t.Cleanup(func() {
		require.NoError(os.RemoveAll(volume2))
	})

	volume3, err := os.MkdirTemp("/tmp", "volume")
	require.NoError(err)
	t.Cleanup(func() {
		require.NoError(os.RemoveAll(volume3))
	})

	config.Volumes = []Volume{
		{Location: volume1, Weight: 100},
		{Location: volume2, Weight: 100},
		{Location: volume3, Weight: 100},
	}

	_, err = NewCAStore(config, tally.NoopScope)
	require.NoError(err)

	// Add one more volume, recreate file store.

	volume4, err := os.MkdirTemp("/tmp", "volume")
	require.NoError(err)
	t.Cleanup(func() {
		require.NoError(os.RemoveAll(volume4))
	})

	config.Volumes = append(config.Volumes, Volume{Location: volume4, Weight: 100})

	_, err = NewCAStore(config, tally.NoopScope)
	require.NoError(err)

	var n1, n2, n3, n4 int
	links, err := os.ReadDir(config.CacheDir)
	require.NoError(err)
	for _, link := range links {
		source, err := os.Readlink(path.Join(config.CacheDir, link.Name()))
		require.NoError(err)
		if strings.HasPrefix(source, volume1) {
			n1++
		}
		if strings.HasPrefix(source, volume2) {
			n2++
		}
		if strings.HasPrefix(source, volume3) {
			n3++
		}
		if strings.HasPrefix(source, volume4) {
			n4++
		}
	}

	// Symlinks should be recreated.
	require.Equal(256, (n1 + n2 + n3 + n4))
	require.True(float32(n1)/256 > float32(0.15))
	require.True(float32(n2)/256 > float32(0.15))
	require.True(float32(n3)/256 > float32(0.15))
	require.True(float32(n4)/256 > float32(0.15))
}

func TestCAStoreCreateUploadFileAndMoveToCache(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	s, err := NewCAStore(config, tally.NoopScope)
	require.NoError(err)

	src := core.DigestFixture().Hex()

	require.NoError(s.CreateUploadFile(src, 100))
	_, err = os.Stat(path.Join(config.UploadDir, src))
	require.NoError(err)

	f, err := s.uploadStore.newFileOp().GetFileReader(src, 0 /* readPartSize */)
	require.NoError(err)
	t.Cleanup(func() {
		require.NoError(f.Close())
	})
	digester := core.NewDigester()
	digest, err := digester.FromReader(f)
	require.NoError(err)
	dst := digest.Hex()

	err = s.MoveUploadFileToCache(src, dst)
	require.NoError(err)
	_, err = os.Stat(path.Join(config.UploadDir, src[:2], src[2:4], src))
	require.True(os.IsNotExist(err))
	_, err = os.Stat(path.Join(config.CacheDir, dst[:2], dst[2:4], dst))
	require.NoError(err)
}

func TestCAStoreCreateUploadFileAndMoveToCacheFailure(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	s, err := NewCAStore(config, tally.NoopScope)
	require.NoError(err)

	src := core.DigestFixture().Hex()

	require.NoError(s.CreateUploadFile(src, 100))
	_, err = os.Stat(path.Join(config.UploadDir, src))
	require.NoError(err)

	f, err := s.uploadStore.newFileOp().GetFileReader(src, 0 /* readPartSize */)
	require.NoError(err)
	t.Cleanup(func() {
		require.NoError(f.Close())
	})
	digester := core.NewDigester()
	digest, err := digester.FromReader(f)
	require.NoError(err)

	dst := core.DigestFixture().Hex()
	err = s.MoveUploadFileToCache(src, dst)
	require.EqualError(err, fmt.Sprintf("verify digest: computed digest sha256:%s doesn't match expected value sha256:%s", digest.Hex(), dst))
	_, err = os.Stat(path.Join(config.UploadDir, src[:2], src[2:4], src))
	require.True(os.IsNotExist(err))
	_, err = os.Stat(path.Join(config.CacheDir, dst[:2], dst[2:4], dst))
	require.True(os.IsNotExist(err))
}

func TestCAStoreCacheCleanupUsesCachedInAgentPolicy(t *testing.T) {
	require := require.New(t)

	const (
		fileSize = 100
		interval = time.Hour
	)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()
	config.CacheCleanup = CleanupConfig{
		Interval:                 interval,
		AggressiveThreshold:      80,
		AggressiveLowerThreshold: 40,
	}

	clk := mockClockFixture()
	s, err := newCAStore(config, tally.NoopScope, clk)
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

func TestCAStoreCreateCacheFile(t *testing.T) {
	require := require.New(t)

	s, cleanup := CAStoreFixture()
	defer cleanup()

	s1 := "buffer"
	computedDigest, err := core.NewDigester().FromBytes([]byte(s1))
	require.NoError(err)
	r1 := strings.NewReader(s1)

	err = s.CreateCacheFile(computedDigest.Hex(), r1)
	require.NoError(err)
	r2, err := s.GetCacheFileReader(computedDigest.Hex())
	require.NoError(err)
	b2, err := io.ReadAll(r2)
	require.NoError(err)
	require.Equal(s1, string(b2))
}

func TestCAStore_GenerateMetadataFromFile(t *testing.T) {
	require := require.New(t)

	s, cleanup := CAStoreFixture()
	defer cleanup()

	const pieceLength = 10
	blob := core.SizedBlobFixture(100, pieceLength)
	require.NoError(s.CreateCacheFile(blob.Digest.Hex(), bytes.NewReader(blob.Content)))

	require.NoError(s.GenerateMetadataFromFile(blob.Digest.Hex(), pieceLength))

	var tm metadata.TorrentMeta
	require.NoError(s.GetCacheFileMetadata(blob.Digest.Hex(), &tm))
	require.Equal(blob.MetaInfo, tm.MetaInfo)
}

func TestCAStore_GenerateMetadataFromFile_CacheFileMissing(t *testing.T) {
	require := require.New(t)

	s, cleanup := CAStoreFixture()
	defer cleanup()

	err := s.GenerateMetadataFromFile(core.DigestFixture().Hex(), 10)
	require.ErrorContains(err, "get cache file")
}

func TestCAStore_GenerateMetadataFromFile_InvalidPieceLength(t *testing.T) {
	require := require.New(t)

	s, cleanup := CAStoreFixture()
	defer cleanup()

	blob := core.NewBlobFixture()
	require.NoError(s.CreateCacheFile(blob.Digest.Hex(), bytes.NewReader(blob.Content)))

	err := s.GenerateMetadataFromFile(blob.Digest.Hex(), 0)
	require.EqualError(err, "create metainfo: piece length must be positive")

	var tm metadata.TorrentMeta
	require.Error(s.GetCacheFileMetadata(blob.Digest.Hex(), &tm))
}

func TestCAStore_GenerateMetadataFromFile_ClosesCacheFile(t *testing.T) {
	require := require.New(t)

	s, cleanup := CAStoreFixture()
	defer cleanup()

	const pieceLength = 10
	blob := core.SizedBlobFixture(100, pieceLength)
	require.NoError(s.CreateCacheFile(blob.Digest.Hex(), bytes.NewReader(blob.Content)))

	// Warm up once, so any descriptor which is opened only on the first call is
	// already part of the baseline count.
	require.NoError(s.GenerateMetadataFromFile(blob.Digest.Hex(), pieceLength))

	before := countOpenFiles(t)

	const calls = 50
	for i := 0; i < calls; i++ {
		require.NoError(s.GenerateMetadataFromFile(blob.Digest.Hex(), pieceLength))
	}

	// A missing Close leaks one descriptor per call, so the count grows by
	// calls. A correct Close leaves it flat. The margin keeps the test stable
	// against unrelated descriptors opened elsewhere in the process.
	leaked := countOpenFiles(t) - before
	require.Less(leaked, calls/5,
		"leaked %d file descriptors over %d calls: GenerateMetadataFromFile must close the cache file reader",
		leaked, calls)
}

// countOpenFiles returns how many file descriptors this process holds open.
// Readdirnames is used instead of os.ReadDir because ReadDir stats every entry,
// which fails on darwin for descriptors that close while the directory is read.
func countOpenFiles(t *testing.T) int {
	t.Helper()

	d, err := os.Open("/dev/fd")
	require.NoError(t, err)
	defer closers.Close(d)

	names, err := d.Readdirnames(-1)
	require.NoError(t, err)
	return len(names)
}

func TestCAStoreConfig_WithMemoryCache(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	require.Equal(uint64(0), config.MemoryCache.MaxSize)
	require.Equal(0, config.MemoryCache.DrainWorkers)
	require.Equal(0, config.MemoryCache.DrainMaxRetries)
	require.Equal(time.Duration(0), config.MemoryCache.TTLInterval)

	config = config.applyDefaults()

	require.Equal(10, config.MemoryCache.DrainWorkers)
	require.Equal(3, config.MemoryCache.DrainMaxRetries)
	require.Equal(5*time.Minute, config.MemoryCache.TTL)
}

func TestCAStore_Init_MemoryCache(t *testing.T) {
	tests := []struct {
		name              string
		memoryCacheConfig MemoryCacheConfig
		expectMemCache    bool
		expectTTLWorker   bool
	}{
		{
			name: "with memory cache",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			expectMemCache:  true,
			expectTTLWorker: true,
		},
		{
			name: "without memory cache",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: false,
			},
			expectMemCache:  false,
			expectTTLWorker: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = tt.memoryCacheConfig

			s, err := NewCAStore(config, tally.NoopScope)
			require.NoError(t, err)
			defer s.Close()

			if tt.expectMemCache {
				require.NotNil(t, s.memCache)
			} else {
				require.Nil(t, s.memCache)
			}

			if tt.expectTTLWorker {
				require.NotNil(t, s.ttlStopChan)
			} else {
				require.Nil(t, s.ttlStopChan)
			}
		})
	}
}

func TestCAStore_TTLCleanup(t *testing.T) {
	tests := []struct {
		name        string
		ttl         time.Duration
		entryAge    time.Duration
		shouldExist bool
	}{
		{
			name:        "removes expired entries",
			ttl:         time.Hour,
			entryAge:    2 * time.Hour,
			shouldExist: false,
		},
		{
			name:        "does not remove fresh entries",
			ttl:         time.Hour,
			entryAge:    30 * time.Minute,
			shouldExist: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     tt.ttl,
			}

			mockClock := clock.NewMock()
			s, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(t, err)
			defer s.Close()

			now := mockClock.Now()
			entry := &cache.MemoryEntry{
				Name:      "test",
				Data:      []byte("test data"),
				CreatedAt: now.Add(-tt.entryAge),
			}
			added := s.memCache.Add(entry)
			require.True(t, added)

			s.cleanupMemoryCacheExpiredEntries()

			result := s.memCache.Get("test")
			if tt.shouldExist {
				require.NotNil(t, result)
			} else {
				require.Nil(t, result)
			}
		})
	}
}

func TestCAStore_CloseWithTTLWorker(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	config.MemoryCache = MemoryCacheConfig{
		Enabled: true,
		MaxSize: 1024 * 1024,
		TTL:     time.Hour,
	}

	s, err := NewCAStore(config, tally.NoopScope)
	require.NoError(err)

	s.Close()
}

func TestCAStore_WriteBlobToCacheWithMetaInfo_Success(t *testing.T) {
	tests := []struct {
		name              string
		memoryCacheConfig MemoryCacheConfig
		testData          []byte
		expectInMemCache  bool
		expectOnDisk      bool
	}{
		{
			name: "memory cache success",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData:         []byte("test data for memory cache"),
			expectInMemCache: true,
			expectOnDisk:     false,
		},
		{
			name: "cache full - fallback to disk",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 100,
				TTL:     time.Hour,
			},
			testData:         make([]byte, 200),
			expectInMemCache: false,
			expectOnDisk:     true,
		},
		{
			name: "cache disabled - write to disk",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: false,
			},
			testData:         []byte("test data"),
			expectInMemCache: false,
			expectOnDisk:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = tt.memoryCacheConfig

			// Initialize test data if needed
			if len(tt.testData) == 200 {
				for i := range tt.testData {
					tt.testData[i] = byte(i % 256)
				}
			}

			mockClock := clock.NewMock()
			s, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(t, err)
			defer s.Close()

			digest, err := core.NewDigester().FromBytes(tt.testData)
			require.NoError(t, err)
			name := digest.Hex()

			err = s.WriteBlobToCacheWithMetaInfo(name, uint64(len(tt.testData)),
				func(w FileReadWriter) error {
					_, err := w.Write(tt.testData)
					return err
				},
				256*1024,
			)

			require.NoError(t, err)

			if config.MemoryCache.Enabled {
				inMemCache := s.CheckInMemCache(name)
				require.Equal(t, tt.expectInMemCache, inMemCache)

				if tt.expectInMemCache {
					entry := s.memCache.Get(name)
					require.NotNil(t, entry, "Blob should be in memory cache")
					require.Equal(t, tt.testData, entry.Data)
					require.NotNil(t, entry.MetaInfo, "MetaInfo should be generated")
				}
			}

			if tt.expectOnDisk {
				r, err := s.GetCacheFileReader(name)
				require.NoError(t, err)
				defer closers.Close(r)
				readData, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, tt.testData, readData, "Blob should be on disk")
			}
		})
	}
}

func TestCAStore_WriteBlobToCacheWithMetaInfo_Errors(t *testing.T) {
	tests := []struct {
		name            string
		writeShouldFail bool
		expectError     bool
	}{
		{
			name:            "write error",
			writeShouldFail: true,
			expectError:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			}

			mockClock := clock.NewMock()
			s, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(t, err)
			defer s.Close()

			testData := []byte("test data")
			digest, err := core.NewDigester().FromBytes(testData)
			require.NoError(t, err)
			name := digest.Hex()

			err = s.WriteBlobToCacheWithMetaInfo(name, uint64(len(testData)),
				func(w FileReadWriter) error {
					if tt.writeShouldFail {
						return fmt.Errorf("write error")
					}
					_, err := w.Write(testData)
					return err
				},
				256*1024,
			)

			if tt.expectError {
				require.Error(t, err)
				require.False(t, s.CheckInMemCache(name), "Blob should not be in memory cache on error")
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestCAStore_WriteBlobToCacheWithMetaInfo_SequentialDuplicates(t *testing.T) {
	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	config.MemoryCache = MemoryCacheConfig{
		Enabled: true,
		MaxSize: 1024 * 1024,
		TTL:     time.Hour,
	}

	mockClock := clock.NewMock()
	s, err := newCAStore(config, tally.NoopScope, mockClock)
	require.NoError(t, err)
	defer s.Close()

	testData := []byte("duplicate test data")
	digest, err := core.NewDigester().FromBytes(testData)
	require.NoError(t, err)
	name := digest.Hex()

	// First write - should add to cache
	err = s.WriteBlobToCacheWithMetaInfo(name, uint64(len(testData)),
		func(w FileReadWriter) error {
			_, err := w.Write(testData)
			return err
		},
		256*1024,
	)
	require.NoError(t, err)
	require.True(t, s.CheckInMemCache(name), "First write should add to memory cache")

	entry := s.memCache.Get(name)
	require.NotNil(t, entry, "Blob should be in cache after first write")
	initialSize := s.memCache.TotalBytes()

	// Second write - should be a no-op (duplicate)
	err = s.WriteBlobToCacheWithMetaInfo(name, uint64(len(testData)),
		func(w FileReadWriter) error {
			_, err := w.Write(testData)
			return err
		},
		256*1024,
	)
	require.NoError(t, err)
	require.True(t, s.CheckInMemCache(name), "Entry should still be in memory cache")

	// Verify no reservation leak
	finalSize := s.memCache.TotalBytes()
	require.Equal(t, initialSize, finalSize, "Cache size should not change on duplicate write")
	require.NotNil(t, s.memCache.Get(name), "Entry should still be in cache")
}

func TestCAStore_WriteBlobToCacheWithMetaInfo_ReservationFails(t *testing.T) {
	tests := []struct {
		name                string
		cacheSize           uint64
		firstBlobSize       int
		secondBlobSize      int
		expectFirstInCache  bool
		expectSecondInCache bool
	}{
		{
			name:                "reservation fails when cache full",
			cacheSize:           1000,
			firstBlobSize:       600,
			secondBlobSize:      500,
			expectFirstInCache:  true,
			expectSecondInCache: false,
		},
		{
			name:                "reservation succeeds when space available",
			cacheSize:           2000,
			firstBlobSize:       600,
			secondBlobSize:      500,
			expectFirstInCache:  true,
			expectSecondInCache: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = MemoryCacheConfig{
				Enabled: true,
				MaxSize: tt.cacheSize,
				TTL:     time.Hour,
			}

			mockClock := clock.NewMock()
			s, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(t, err)
			defer s.Close()

			// Add first blob
			data1 := make([]byte, tt.firstBlobSize)
			digest1, err := core.NewDigester().FromBytes(data1)
			require.NoError(t, err)

			err = s.WriteBlobToCacheWithMetaInfo(digest1.Hex(), uint64(tt.firstBlobSize),
				func(w FileReadWriter) error {
					_, err := w.Write(data1)
					return err
				},
				256*1024,
			)
			require.NoError(t, err)
			require.Equal(t, tt.expectFirstInCache, s.CheckInMemCache(digest1.Hex()))

			// Try to add second blob
			data2 := make([]byte, tt.secondBlobSize)
			for i := range data2 {
				data2[i] = byte(i % 256)
			}
			digest2, err := core.NewDigester().FromBytes(data2)
			require.NoError(t, err)

			err = s.WriteBlobToCacheWithMetaInfo(digest2.Hex(), uint64(tt.secondBlobSize),
				func(w FileReadWriter) error {
					_, err := w.Write(data2)
					return err
				},
				256*1024,
			)

			require.NoError(t, err)
			inMemCache := s.CheckInMemCache(digest2.Hex())
			require.Equal(t, tt.expectSecondInCache, inMemCache)

			if tt.expectSecondInCache {
				entry := s.memCache.Get(digest2.Hex())
				require.NotNil(t, entry, "Second blob should be in cache")
			} else {
				// Only verify on disk when not in cache
				r, err := s.GetCacheFileReader(digest2.Hex())
				require.NoError(t, err)
				defer closers.Close(r)
				readData, err := io.ReadAll(r)
				require.NoError(t, err)
				require.Equal(t, data2, readData, "Second blob should be on disk")
			}
		})
	}
}

func TestCAStore_WriteBlobToCacheWithMetaInfo_Multiple(t *testing.T) {
	tests := []struct {
		name             string
		entries          []string
		expectedQueueLen int
	}{
		{
			name:             "single entry",
			entries:          []string{"data1"},
			expectedQueueLen: 1,
		},
		{
			name:             "three entries",
			entries:          []string{"data1", "data2", "data3"},
			expectedQueueLen: 3,
		},
		{
			name:             "five entries",
			entries:          []string{"data1", "data2", "data3", "data4", "data5"},
			expectedQueueLen: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = MemoryCacheConfig{
				Enabled: true,
				MaxSize: 10 * 1024 * 1024,
				TTL:     time.Hour,
			}

			mockClock := clock.NewMock()
			s, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(t, err)
			defer s.Close()

			for _, dataStr := range tt.entries {
				data := []byte(dataStr)
				digest, err := core.NewDigester().FromBytes(data)
				require.NoError(t, err)
				name := digest.Hex()

				err = s.WriteBlobToCacheWithMetaInfo(name, uint64(len(data)),
					func(w FileReadWriter) error {
						_, err := w.Write(data)
						return err
					},
					256*1024,
				)

				require.NoError(t, err)
				require.True(t, s.CheckInMemCache(name), "Blob %s should be added to memory cache", dataStr)
			}

			s.drain.mu.Lock()
			queueLen := s.drain.queue.Len()
			s.drain.mu.Unlock()
			require.Equal(t, tt.expectedQueueLen, queueLen)
		})
	}
}

func TestCAStore_ConcurrentDuplicateWrites(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()

	config.MemoryCache = MemoryCacheConfig{
		Enabled: true,
		MaxSize: 1024 * 1024,
		TTL:     time.Hour,
	}

	mockClock := clock.NewMock()
	s, err := newCAStore(config, tally.NoopScope, mockClock)
	require.NoError(err)
	defer s.Close()

	testData := []byte("concurrent test data")
	digest, err := core.NewDigester().FromBytes(testData)
	require.NoError(err)
	name := digest.Hex()

	initialSize := s.memCache.TotalBytes()

	// Write same blob concurrently 10 times
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(s.WriteBlobToCacheWithMetaInfo(name, uint64(len(testData)),
				func(w FileReadWriter) error {
					_, err := w.Write(testData)
					return err
				},
				256*1024,
			))
		}()
	}
	wg.Wait()

	// Verify no reservation leak - exactly one entry added
	expectedSize := initialSize + uint64(len(testData))
	require.Equal(expectedSize, s.memCache.TotalBytes(), "No reservation leak")
	require.True(s.CheckInMemCache(name), "Entry should be in cache")
}

func TestCAStore_DrainWorkers(t *testing.T) {
	tests := []struct {
		name            string
		drainWorkers    int
		drainMaxRetries int
		blobSize        uint64
		chunkSize       uint64
	}{
		{
			name:            "single worker drains blob",
			drainWorkers:    1,
			drainMaxRetries: 3,
			blobSize:        1024,
			chunkSize:       256,
		},
		{
			name:            "multiple workers drain blob",
			drainWorkers:    2,
			drainMaxRetries: 3,
			blobSize:        1024,
			chunkSize:       256,
		},
		{
			name:            "large blob",
			drainWorkers:    2,
			drainMaxRetries: 3,
			blobSize:        10 * 1024,
			chunkSize:       1024,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := CAStoreConfig{
				UploadDir: t.TempDir(),
				CacheDir:  t.TempDir(),
				MemoryCache: MemoryCacheConfig{
					Enabled:         true,
					MaxSize:         1024 * 1024,
					DrainWorkers:    tt.drainWorkers,
					DrainMaxRetries: tt.drainMaxRetries,
					TTL:             time.Hour,
				},
			}

			mockClock := clock.NewMock()
			cas, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(t, err)
			defer cas.Close()

			// Create a test blob
			blob := core.SizedBlobFixture(tt.blobSize, tt.chunkSize)

			// Write to cache (should go to memory)
			err = cas.WriteBlobToCacheWithMetaInfo(
				blob.Digest.Hex(),
				uint64(len(blob.Content)),
				func(w FileReadWriter) error {
					_, err := w.Write(blob.Content)
					return err
				},
				256*1024,
			)
			require.NoError(t, err)

			// Verify blob is in memory cache
			entry := cas.memCache.Get(blob.Digest.Hex())
			require.NotNil(t, entry, "Blob should be in memory cache")

			// Poll until blob is drained or timeout
			require.NoError(t, testutil.PollUntilTrue(500*time.Millisecond, func() bool {
				mockClock.Add(100 * time.Millisecond)
				return cas.memCache.Get(blob.Digest.Hex()) == nil
			}))
			// Verify blob is on disk
			reader, err := cas.GetCacheFileReader(blob.Digest.Hex())
			require.NoError(t, err)
			defer closers.Close(reader)

			diskData := make([]byte, len(blob.Content))
			_, err = reader.Read(diskData)
			require.NoError(t, err)
			require.Equal(t, blob.Content, diskData, "Disk data should match original")
		})
	}
}

func TestCAStore_GetCacheFileReader(t *testing.T) {
	tests := []struct {
		name              string
		memoryCacheConfig MemoryCacheConfig
		testData          string
		addToMemory       bool
		addToDisk         bool
	}{
		{
			name: "read from memory cache",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData:    "test data from memory",
			addToMemory: true,
			addToDisk:   false,
		},
		{
			name: "read from disk when memory cache disabled",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: false,
			},
			testData:    "test data no memory cache",
			addToMemory: false,
			addToDisk:   true,
		},
		{
			name: "read from disk when memory cache enabled",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData:    "test data from disk",
			addToMemory: false,
			addToDisk:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = tt.memoryCacheConfig

			s, err := NewCAStore(config, tally.NoopScope)
			require.NoError(t, err)
			defer s.Close()

			if !tt.memoryCacheConfig.Enabled {
				require.Nil(t, s.memCache)
			}

			data := []byte(tt.testData)
			digest, err := core.NewDigester().FromBytes(data)
			require.NoError(t, err)
			name := digest.Hex()

			if tt.addToMemory {
				entry := &cache.MemoryEntry{
					Name:      name,
					Data:      data,
					CreatedAt: time.Now(),
				}
				added := s.memCache.Add(entry)
				require.True(t, added)
			}

			if tt.addToDisk {
				err = s.CreateCacheFile(name, bytes.NewReader(data))
				require.NoError(t, err)
			}

			// Read from cache
			reader, err := s.GetCacheFileReader(name)
			require.NoError(t, err)
			defer closers.Close(reader)

			readData, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.Equal(t, data, readData)
		})
	}
}

func TestCAStore_GetCacheFileMetadata(t *testing.T) {
	tests := []struct {
		name              string
		memoryCacheConfig MemoryCacheConfig
		testData          string
	}{
		{
			name: "read metadata from memory",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData: "test data for metadata",
		},
		{
			name: "read metadata from disk when not in memory",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData: "test data from disk",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = tt.memoryCacheConfig

			s, err := NewCAStore(config, tally.NoopScope)
			require.NoError(t, err)
			defer s.Close()

			data := []byte(tt.testData)
			digest, err := core.NewDigester().FromBytes(data)
			require.NoError(t, err)
			name := digest.Hex()

			metaInfo, err := core.NewMetaInfo(digest, bytes.NewReader(data), 256*1024)
			require.NoError(t, err)

			if tt.name == "read metadata from memory" {
				// Add to memory cache
				entry := &cache.MemoryEntry{
					Name:      name,
					Data:      data,
					MetaInfo:  metaInfo,
					CreatedAt: time.Now(),
				}
				added := s.memCache.Add(entry)
				require.True(t, added)
			} else {
				// Write to disk only
				err = s.CreateCacheFile(name, bytes.NewReader(data))
				require.NoError(t, err)

				tm := metadata.NewTorrentMeta(metaInfo)
				_, err = s.SetCacheFileMetadata(name, tm)
				require.NoError(t, err)
			}

			// Read metadata
			tm := metadata.NewTorrentMeta(nil)
			err = s.GetCacheFileMetadata(name, tm)
			require.NoError(t, err)
			require.NotNil(t, tm.MetaInfo)
			require.Equal(t, digest, tm.MetaInfo.Digest())
		})
	}
}

func TestCAStore_GetCacheFileStat(t *testing.T) {
	tests := []struct {
		name              string
		memoryCacheConfig MemoryCacheConfig
		testData          string
	}{
		{
			name: "get stat from memory",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData: "test data for stat",
		},
		{
			name: "get stat with large data",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			testData: string(make([]byte, 10000)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = tt.memoryCacheConfig

			s, err := NewCAStore(config, tally.NoopScope)
			require.NoError(t, err)
			defer s.Close()

			data := []byte(tt.testData)
			digest, err := core.NewDigester().FromBytes(data)
			require.NoError(t, err)
			name := digest.Hex()

			entry := &cache.MemoryEntry{
				Name:      name,
				Data:      data,
				CreatedAt: time.Now(),
			}
			added := s.memCache.Add(entry)
			require.True(t, added)

			// Get stat from memory
			fi, err := s.GetCacheFileStat(name)
			require.NoError(t, err)
			require.Equal(t, name, fi.Name())
			require.Equal(t, int64(len(data)), fi.Size())
			require.False(t, fi.IsDir())
		})
	}
}

func TestCAStore_ListCacheFiles(t *testing.T) {
	tests := []struct {
		name              string
		memoryCacheConfig MemoryCacheConfig
		memoryEntries     []string
		diskEntries       []string
	}{
		{
			name: "includes both memory and disk files",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			memoryEntries: []string{"in memory only"},
			diskEntries:   []string{"on disk only"},
		},
		{
			name: "includes multiple memory entries",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: true,
				MaxSize: 1024 * 1024,
				TTL:     time.Hour,
			},
			memoryEntries: []string{"memory1", "memory2", "memory3"},
			diskEntries:   []string{"disk1"},
		},
		{
			name: "memory cache disabled lists only disk",
			memoryCacheConfig: MemoryCacheConfig{
				Enabled: false,
			},
			memoryEntries: []string{},
			diskEntries:   []string{"disk1", "disk2"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()

			config.MemoryCache = tt.memoryCacheConfig

			s, err := NewCAStore(config, tally.NoopScope)
			require.NoError(t, err)
			defer s.Close()

			expectedFiles := make(map[string]bool)

			// Add entries to memory
			for _, dataStr := range tt.memoryEntries {
				data := []byte(dataStr)
				digest, err := core.NewDigester().FromBytes(data)
				require.NoError(t, err)
				name := digest.Hex()

				entry := &cache.MemoryEntry{
					Name:      name,
					Data:      data,
					CreatedAt: time.Now(),
				}
				added := s.memCache.Add(entry)
				require.True(t, added)

				expectedFiles[name] = true
			}

			// Add entries to disk
			for _, dataStr := range tt.diskEntries {
				data := []byte(dataStr)
				digest, err := core.NewDigester().FromBytes(data)
				require.NoError(t, err)
				name := digest.Hex()

				err = s.CreateCacheFile(name, bytes.NewReader(data))
				require.NoError(t, err)

				expectedFiles[name] = true
			}

			// List should include all expected files
			files, err := s.ListCacheFiles()
			require.NoError(t, err)

			fileMap := make(map[string]bool)
			for _, f := range files {
				fileMap[f] = true
			}

			for name := range expectedFiles {
				require.True(t, fileMap[name], "Should include file: %s", name)
			}
		})
	}
}

func TestGetCacheFileMetadata_MemoryCache_NoCopy(t *testing.T) {
	require := require.New(t)

	config, cleanup := CAStoreConfigFixture()
	defer cleanup()
	config.MemoryCache = MemoryCacheConfig{
		Enabled:         true,
		MaxSize:         100 * 1024 * 1024,
		DrainWorkers:    1,
		DrainMaxRetries: 3,
		TTL:             time.Hour,
		TTLInterval:     time.Hour,
	}

	mockClock := clock.NewMock()
	s, err := newCAStore(config, tally.NoopScope, mockClock)
	require.NoError(err)
	defer s.Close()

	blob := core.SizedBlobFixture(1024, 256)
	name := blob.Digest.Hex()
	err = s.WriteBlobToCacheWithMetaInfo(
		name,
		uint64(len(blob.Content)),
		func(w FileReadWriter) error {
			_, err := w.Write(blob.Content)
			return err
		},
		256,
	)
	require.NoError(err)
	require.True(s.CheckInMemCache(name))

	cached := s.memCache.Get(name)
	require.NotNil(cached)
	require.NotNil(cached.MetaInfo)

	// First read: pointer should match the cache entry's MetaInfo (no copy).
	var tm1 metadata.TorrentMeta
	require.NoError(s.GetCacheFileMetadata(name, &tm1))
	require.Same(cached.MetaInfo, tm1.MetaInfo,
		"GetCacheFileMetadata should return the cached *MetaInfo without copying")

	// Second read: same again — confirms the path is deterministic, not a one-shot.
	var tm2 metadata.TorrentMeta
	require.NoError(s.GetCacheFileMetadata(name, &tm2))
	require.Same(cached.MetaInfo, tm2.MetaInfo)
}

func BenchmarkGetCacheFileMetadata_MemoryCache(b *testing.B) {
	cases := []struct {
		name        string
		blobSize    uint64
		pieceLength uint64
	}{
		// Vary blob size at fixed 256 KB pieces (realistic Docker layer scaling).
		{"1MB_4pc", 1 << 20, 256 << 10},
		{"16MB_64pc", 16 << 20, 256 << 10},
		{"64MB_256pc", 64 << 20, 256 << 10},
		// Vary piece count at fixed 16 MB blob (isolates piece-count cost).
		{"16MB_4pc_4MBpc", 16 << 20, 4 << 20},
		{"16MB_16pc_1MBpc", 16 << 20, 1 << 20},
		{"16MB_1024pc_16KBpc", 16 << 20, 16 << 10},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			config, cleanup := CAStoreConfigFixture()
			defer cleanup()
			config.MemoryCache = MemoryCacheConfig{
				Enabled:         true,
				MaxSize:         512 << 20,
				DrainWorkers:    1,
				DrainMaxRetries: 3,
				TTL:             time.Hour,
				TTLInterval:     time.Hour,
			}

			// Mock clock keeps the drain worker's ticker from firing, so the entry
			// stays in the memory cache for the duration of the benchmark.
			mockClock := clock.NewMock()
			s, err := newCAStore(config, tally.NoopScope, mockClock)
			require.NoError(b, err)
			defer func() {
				b.StopTimer()
				s.Close()
			}()

			blob := core.SizedBlobFixture(tc.blobSize, tc.pieceLength)
			name := blob.Digest.Hex()
			err = s.WriteBlobToCacheWithMetaInfo(
				name,
				uint64(len(blob.Content)),
				func(w FileReadWriter) error {
					_, err := w.Write(blob.Content)
					return err
				},
				int64(tc.pieceLength),
			)
			require.NoError(b, err)
			require.True(b, s.CheckInMemCache(name))

			b.ResetTimer()
			b.ReportAllocs()
			for b.Loop() {
				var tm metadata.TorrentMeta
				if err := s.GetCacheFileMetadata(name, &tm); err != nil {
					b.Fatal(err)
				}
				if tm.MetaInfo == nil {
					b.Fatal("nil MetaInfo")
				}
			}
		})
	}
}

// newDeleteTestStore builds a CAStore on a mock clock that is never
// advanced, so drain workers never tick and tests drive drainNext manually.
func newDeleteTestStore(t *testing.T, memoryCacheEnabled bool) *CAStore {
	t.Helper()

	config, cleanup := CAStoreConfigFixture()
	t.Cleanup(cleanup)
	if memoryCacheEnabled {
		config.MemoryCache = MemoryCacheConfig{
			Enabled: true,
			MaxSize: 1024 * 1024,
			TTL:     time.Hour,
		}
	}
	s, err := newCAStore(config, tally.NoopScope, clock.NewMock())
	require.NoError(t, err)
	t.Cleanup(s.Close)
	return s
}

func writeBlobToMemory(t *testing.T, s *CAStore, data string) string {
	t.Helper()

	digest, err := core.NewDigester().FromBytes([]byte(data))
	require.NoError(t, err)
	name := digest.Hex()
	require.NoError(t, s.WriteBlobToCacheWithMetaInfo(name, uint64(len(data)),
		func(w FileReadWriter) error {
			_, err := w.Write([]byte(data))
			return err
		}, 256*1024))
	require.True(t, s.CheckInMemCache(name))
	return name
}

func requireBlobAbsent(t *testing.T, s *CAStore, name string) {
	t.Helper()

	if s.memCache != nil {
		require.False(t, s.CheckInMemCache(name), "blob should not be in memory cache")
	}
	_, err := s.GetCacheFileStat(name)
	require.True(t, os.IsNotExist(err), "expected not-exist stat, got %v", err)
	files, err := s.ListCacheFiles()
	require.NoError(t, err)
	require.NotContains(t, files, name)
}

func requireBlobContent(t *testing.T, s *CAStore, name, data string) {
	t.Helper()

	r, err := s.GetCacheFileReader(name)
	require.NoError(t, err)
	defer closers.Close(r)
	b, err := io.ReadAll(r)
	require.NoError(t, err)
	require.Equal(t, data, string(b))
}

func TestCAStore_DeleteCacheFile(t *testing.T) {
	tests := []struct {
		name               string
		memoryCacheEnabled bool
		run                func(t *testing.T, s *CAStore)
	}{
		{
			name:               "memory-only entry",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				name := writeBlobToMemory(t, s, "memory only")
				require.NoError(t, s.DeleteCacheFile(name))
				requireBlobAbsent(t, s, name)
				// The queued drain write must not resurrect the blob.
				s.drainNext()
				requireBlobAbsent(t, s, name)
			},
		},
		{
			name:               "deleting one blob does not cancel another",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				a := writeBlobToMemory(t, s, "blob a")
				b := writeBlobToMemory(t, s, "blob b")
				require.NoError(t, s.DeleteCacheFile(a))
				requireBlobAbsent(t, s, a)
				// B's pending write still drains to disk.
				s.drainNext()
				require.False(t, s.CheckInMemCache(b))
				requireBlobContent(t, s, b, "blob b")
			},
		},
		{
			name:               "two queued items for one name",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				name := writeBlobToMemory(t, s, "queued twice")
				s.addItemForDiskSync(&drainItem{entry: s.memCache.Get(name)})
				require.NoError(t, s.DeleteCacheFile(name))
				s.drain.mu.Lock()
				queueLen := s.drain.queue.Len()
				s.drain.mu.Unlock()
				require.Equal(t, 0, queueLen)
				s.drainNext()
				requireBlobAbsent(t, s, name)
			},
		},
		{
			name:               "in-flight drain item is cancelled and awaited",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				name := writeBlobToMemory(t, s, "in flight")
				item := s.dequeueNextDrainItem()
				require.NotNil(t, item)

				deleteErr := make(chan error, 1)
				go func() { deleteErr <- s.DeleteCacheFile(name) }()
				// Wait until the delete has claimed the memory copy;
				// the in-flight item is marked cancelled in the same
				// lock hold, before the pop.
				require.Eventually(t, func() bool {
					return s.memCache.Get(name) == nil
				}, 5*time.Second, time.Millisecond)
				// The delete must not return while the worker could
				// still write the blob back.
				select {
				case err := <-deleteErr:
					t.Fatalf("DeleteCacheFile returned %v before in-flight drain finished", err)
				case <-time.After(50 * time.Millisecond):
				}
				s.drainItem(item)
				require.NoError(t, <-deleteErr)
				requireBlobAbsent(t, s, name)
				s.drainNext()
				requireBlobAbsent(t, s, name)
			},
		},
		{
			name:               "cancelled worker does not evict newer entry",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				name := writeBlobToMemory(t, s, "recreated")
				item := s.dequeueNextDrainItem()
				require.NotNil(t, item)

				deleteErr := make(chan error, 1)
				go func() { deleteErr <- s.DeleteCacheFile(name) }()
				require.Eventually(t, func() bool {
					return s.memCache.Get(name) == nil
				}, 5*time.Second, time.Millisecond)

				// Re-create the same blob while the old delete waits.
				writeBlobToMemory(t, s, "recreated")
				s.drainItem(item)
				require.NoError(t, <-deleteErr)
				require.True(t, s.CheckInMemCache(name),
					"newer entry must survive the old worker finishing")
				s.drainNext()
				requireBlobContent(t, s, name, "recreated")
			},
		},
		{
			name:               "disk-only entry",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				data := "disk only"
				digest, err := core.NewDigester().FromBytes([]byte(data))
				require.NoError(t, err)
				name := digest.Hex()
				require.NoError(t, s.CreateCacheFile(name, strings.NewReader(data)))
				require.NoError(t, s.DeleteCacheFile(name))
				requireBlobAbsent(t, s, name)
			},
		},
		{
			name:               "memory and disk entry",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				data := "memory and disk"
				digest, err := core.NewDigester().FromBytes([]byte(data))
				require.NoError(t, err)
				name := digest.Hex()
				require.NoError(t, s.CreateCacheFile(name, strings.NewReader(data)))
				writeBlobToMemory(t, s, data)
				require.NoError(t, s.DeleteCacheFile(name))
				requireBlobAbsent(t, s, name)
				s.drainNext()
				requireBlobAbsent(t, s, name)
			},
		},
		{
			name:               "persisted and in-memory entry",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				data := "persisted"
				digest, err := core.NewDigester().FromBytes([]byte(data))
				require.NoError(t, err)
				name := digest.Hex()
				require.NoError(t, s.CreateCacheFile(name, strings.NewReader(data)))
				_, err = s.SetCacheFileMetadata(name, metadata.NewPersist(true))
				require.NoError(t, err)
				writeBlobToMemory(t, s, data)

				// The memory copy is dropped before the disk delete,
				// so the persisted disk copy remains and the caller
				// sees ErrFilePersisted.
				require.ErrorIs(t, s.DeleteCacheFile(name), base.ErrFilePersisted)
				require.False(t, s.CheckInMemCache(name))
				requireBlobContent(t, s, name, data)
				s.drainNext()
				requireBlobContent(t, s, name, data)
			},
		},
		{
			name:               "missing entry",
			memoryCacheEnabled: true,
			run: func(t *testing.T, s *CAStore) {
				err := s.DeleteCacheFile(core.DigestFixture().Hex())
				require.True(t, os.IsNotExist(err), "expected not-exist, got %v", err)
			},
		},
		{
			name:               "memory cache disabled",
			memoryCacheEnabled: false,
			run: func(t *testing.T, s *CAStore) {
				data := "no memory cache"
				digest, err := core.NewDigester().FromBytes([]byte(data))
				require.NoError(t, err)
				name := digest.Hex()
				require.NoError(t, s.CreateCacheFile(name, strings.NewReader(data)))
				require.NoError(t, s.DeleteCacheFile(name))
				requireBlobAbsent(t, s, name)
				err = s.DeleteCacheFile(name)
				require.True(t, os.IsNotExist(err), "expected not-exist, got %v", err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := newDeleteTestStore(t, tt.memoryCacheEnabled)
			tt.run(t, s)
		})
	}
}

func TestCAStore_DeleteCacheFile_ConcurrentDoubleDelete(t *testing.T) {
	s := newDeleteTestStore(t, true)
	name := writeBlobToMemory(t, s, "delete me twice")

	errs := make([]error, 2)
	var wg sync.WaitGroup
	for i := range errs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = s.DeleteCacheFile(name)
		}()
	}
	wg.Wait()

	nilCount := 0
	for _, err := range errs {
		if err == nil {
			nilCount++
		} else {
			require.True(t, os.IsNotExist(err), "expected not-exist, got %v", err)
		}
	}
	require.Equal(t, 1, nilCount, "exactly one concurrent delete should succeed")
	s.drainNext()
	requireBlobAbsent(t, s, name)
}

// TestCAStore_DeleteCacheFile_ConcurrentAddAndDelete races the real enqueue
// path (WriteBlobToCacheWithMetaInfo, whose cache add and drain enqueue are
// atomic under drain.mu) against DeleteCacheFile. Either the add linearizes
// first and the delete removes the blob for good, or the delete linearizes
// first, reports not-exist, and the added blob remains.
func TestCAStore_DeleteCacheFile_ConcurrentAddAndDelete(t *testing.T) {
	s := newDeleteTestStore(t, true)

	for i := 0; i < 20; i++ {
		data := fmt.Sprintf("concurrent add delete %d", i)
		digest, err := core.NewDigester().FromBytes([]byte(data))
		require.NoError(t, err)
		name := digest.Hex()

		var wg sync.WaitGroup
		var addErr, deleteErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			addErr = s.WriteBlobToCacheWithMetaInfo(name, uint64(len(data)),
				func(w FileReadWriter) error {
					_, err := w.Write([]byte(data))
					return err
				}, 256*1024)
		}()
		go func() {
			defer wg.Done()
			deleteErr = s.DeleteCacheFile(name)
		}()
		wg.Wait()
		require.NoError(t, addErr)

		if deleteErr == nil {
			s.drainNext()
			requireBlobAbsent(t, s, name)
		} else {
			require.True(t, os.IsNotExist(deleteErr), "expected not-exist, got %v", deleteErr)
			require.True(t, s.CheckInMemCache(name))
			require.NoError(t, s.DeleteCacheFile(name))
		}
	}
}
