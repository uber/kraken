// Copyright (c) 2016-2025 Uber Technologies, Inc.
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

package cache

import (
	"fmt"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/kraken/core"
)

func TestBlobMemoryCache_Add(t *testing.T) {
	tests := []struct {
		name            string
		maxSize         uint64
		entries         []*MemoryEntry
		expectedAdded   []bool
		expectedEntries int
		expectedBytes   uint64
	}{
		{
			name:    "success",
			maxSize: 1000,
			entries: []*MemoryEntry{
				{Name: "blob1", Data: make([]byte, 500), CreatedAt: time.Now()},
			},
			expectedAdded:   []bool{true},
			expectedEntries: 1,
			expectedBytes:   500,
		},
		{
			name:    "insufficient space",
			maxSize: 1000,
			entries: []*MemoryEntry{
				{Name: "blob1", Data: make([]byte, 1500), CreatedAt: time.Now()},
			},
			expectedAdded:   []bool{false},
			expectedEntries: 0,
			expectedBytes:   0,
		},
		{
			name:    "already exists",
			maxSize: 2000,
			entries: []*MemoryEntry{
				{Name: "blob1", Data: make([]byte, 500), CreatedAt: time.Now()},
				{Name: "blob1", Data: make([]byte, 500), CreatedAt: time.Now()},
			},
			expectedAdded:   []bool{true, false}, // Second returns false (already exists)
			expectedEntries: 1,
			expectedBytes:   500,
		},
		{
			name:    "zero max size",
			maxSize: 0,
			entries: []*MemoryEntry{
				{Name: "blob1", Data: make([]byte, 100), CreatedAt: time.Now()},
			},
			expectedAdded:   []bool{false},
			expectedEntries: 0,
			expectedBytes:   0,
		},
		{
			name:    "exact capacity",
			maxSize: 1000,
			entries: []*MemoryEntry{
				{Name: "blob1", Data: make([]byte, 1000), CreatedAt: time.Now()},
			},
			expectedAdded:   []bool{true},
			expectedEntries: 1,
			expectedBytes:   1000,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := NewBlobMemoryCache(
				BlobMemoryCacheConfig{MaxSize: tt.maxSize},
				tally.NoopScope,
			)

			for i, entry := range tt.entries {
				// Try to reserve space first
				reserved := cache.TryReserve(entry.Size())

				var added bool
				if reserved {
					added = cache.AddWithReservation(entry, entry.Size())
				} else {
					// Reservation failed, cannot add
					added = false
				}

				assert.Equal(t, tt.expectedAdded[i], added)
			}

			assert.Equal(t, tt.expectedEntries, cache.NumEntries())
			assert.Equal(t, tt.expectedBytes, cache.TotalBytes())
		})
	}
}

func TestBlobMemoryCache_Add_UnreservedAccounting(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 100},
		tally.NoopScope,
	)

	require.True(t, cache.Add(&MemoryEntry{Name: "blob1", Data: make([]byte, 60)}))
	assert.Equal(t, uint64(60), cache.TotalBytes())
	assert.False(t, cache.Add(&MemoryEntry{Name: "blob2", Data: make([]byte, 50)}))
	assert.False(t, cache.Add(nil))
	assert.Equal(t, 1, cache.NumEntries())
	assert.Equal(t, uint64(60), cache.TotalBytes())
}

func TestBlobMemoryCache_Add_MultipleBlobs(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 2000},
		tally.NoopScope,
	)

	// Add multiple blobs
	for i := 0; i < 3; i++ {
		entry := &MemoryEntry{
			Name:      fmt.Sprintf("blob%d", i),
			Data:      make([]byte, 500),
			CreatedAt: time.Now(),
		}

		reserved := cache.TryReserve(entry.Size())
		require.True(t, reserved)

		require.True(t, cache.AddWithReservation(entry, entry.Size()))
	}

	assert.Equal(t, uint64(1500), cache.TotalBytes())
	assert.Equal(t, 3, cache.NumEntries())

	// Try to add one more that exceeds capacity
	entry := &MemoryEntry{
		Name:      "blob4",
		Data:      make([]byte, 600),
		CreatedAt: time.Now(),
	}

	reserved := cache.TryReserve(entry.Size())
	assert.False(t, reserved, "Should fail to reserve when total would exceed capacity")
	assert.Equal(t, uint64(1500), cache.TotalBytes(), "Size should not change")
	assert.Equal(t, 3, cache.NumEntries())
}

func TestBlobMemoryCache_Get(t *testing.T) {
	tests := []struct {
		name             string
		setupEntry       *MemoryEntry
		lookupKey        string
		expectFound      bool
		expectedName     string
		expectedDataSize int
	}{
		{
			name: "hit",
			setupEntry: &MemoryEntry{
				Name:      "blob1",
				Data:      []byte("test data"),
				CreatedAt: time.Now(),
			},
			lookupKey:        "blob1",
			expectFound:      true,
			expectedName:     "blob1",
			expectedDataSize: 9,
		},
		{
			name:        "miss",
			setupEntry:  nil,
			lookupKey:   "nonexistent",
			expectFound: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := NewBlobMemoryCache(
				BlobMemoryCacheConfig{MaxSize: 1000},
				tally.NoopScope,
			)

			if tt.setupEntry != nil {
				reserved := cache.TryReserve(tt.setupEntry.Size())
				require.True(t, reserved)
				require.True(t, cache.AddWithReservation(tt.setupEntry, tt.setupEntry.Size()))
			}

			result := cache.Get(tt.lookupKey)

			if tt.expectFound {
				require.NotNil(t, result)
				assert.Equal(t, tt.expectedName, result.Name)
				assert.Equal(t, uint64(tt.expectedDataSize), result.Size())
			} else {
				assert.Nil(t, result)
			}
		})
	}
}

func TestBlobMemoryCache_Get_WithMetaInfo(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 1000},
		tally.NoopScope,
	)

	digest := core.DigestFixture()
	metaInfo := core.MetaInfoFixture()
	entry := &MemoryEntry{
		Name:      digest.Hex(),
		Data:      []byte("test data"),
		MetaInfo:  metaInfo,
		CreatedAt: time.Now(),
	}

	reserved := cache.TryReserve(entry.Size())
	require.True(t, reserved)
	require.True(t, cache.AddWithReservation(entry, entry.Size()))

	result := cache.Get(digest.Hex())

	require.NotNil(t, result)
	assert.Equal(t, metaInfo, result.MetaInfo)
}

func TestBlobMemoryCache_Remove(t *testing.T) {
	tests := []struct {
		name          string
		setupEntry    *MemoryEntry
		removeKey     string
		expectedSize  int
		expectedBytes uint64
		shouldExist   bool
	}{
		{
			name: "existing entry",
			setupEntry: &MemoryEntry{
				Name:      "blob1",
				Data:      make([]byte, 500),
				CreatedAt: time.Now(),
			},
			removeKey:     "blob1",
			expectedSize:  0,
			expectedBytes: 0,
			shouldExist:   false,
		},
		{
			name:          "non-existent entry",
			setupEntry:    nil,
			removeKey:     "nonexistent",
			expectedSize:  0,
			expectedBytes: 0,
			shouldExist:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := NewBlobMemoryCache(
				BlobMemoryCacheConfig{MaxSize: 1000},
				tally.NoopScope,
			)

			if tt.setupEntry != nil {
				reserved := cache.TryReserve(tt.setupEntry.Size())
				require.True(t, reserved)
				require.True(t, cache.AddWithReservation(tt.setupEntry, tt.setupEntry.Size()))
			}

			cache.Remove(tt.removeKey)

			if tt.shouldExist {
				assert.NotNil(t, cache.Get(tt.removeKey))
			} else {
				assert.Nil(t, cache.Get(tt.removeKey))
			}
			assert.Equal(t, tt.expectedBytes, cache.TotalBytes())
			assert.Equal(t, tt.expectedSize, cache.NumEntries())
		})
	}
}

func TestBlobMemoryCache_Remove_AllowsReAdd(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 1000},
		tally.NoopScope,
	)

	entry1 := &MemoryEntry{
		Name:      "blob1",
		Data:      make([]byte, 600),
		CreatedAt: time.Now(),
	}
	reserved := cache.TryReserve(entry1.Size())
	require.True(t, reserved)
	require.True(t, cache.AddWithReservation(entry1, entry1.Size()))

	// Try to add another blob - should fail due to capacity
	entry2 := &MemoryEntry{
		Name:      "blob2",
		Data:      make([]byte, 500),
		CreatedAt: time.Now(),
	}
	reserved = cache.TryReserve(entry2.Size())
	assert.False(t, reserved)

	// Remove first blob
	cache.Remove("blob1")

	// Now second blob should fit
	reserved = cache.TryReserve(entry2.Size())
	require.True(t, reserved)
	require.True(t, cache.AddWithReservation(entry2, entry2.Size()))
	assert.Equal(t, uint64(500), cache.TotalBytes())
}

func TestBlobMemoryCache_ConcurrentAdd(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 100000},
		tally.NoopScope,
	)

	var wg sync.WaitGroup
	numGoroutines := 50
	entriesPerGoroutine := 10

	// Concurrent adds
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < entriesPerGoroutine; j++ {
				entry := &MemoryEntry{
					Name:      fmt.Sprintf("blob-%d-%d", id, j),
					Data:      make([]byte, 100),
					CreatedAt: time.Now(),
				}
				reserved := cache.TryReserve(entry.Size())
				if reserved {
					cache.AddWithReservation(entry, entry.Size())
				}
			}
		}(i)
	}

	wg.Wait()

	// All entries should be added (no race conditions)
	assert.Equal(t, numGoroutines*entriesPerGoroutine, cache.NumEntries())
	assert.Equal(t, uint64(numGoroutines*entriesPerGoroutine*100), cache.TotalBytes())
}

func TestBlobMemoryCache_ConcurrentReadWrite(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 10000},
		tally.NoopScope,
	)

	// Pre-populate cache
	for i := 0; i < 10; i++ {
		entry := &MemoryEntry{
			Name:      fmt.Sprintf("blob%d", i),
			Data:      make([]byte, 100),
			CreatedAt: time.Now(),
		}
		reserved := cache.TryReserve(entry.Size())
		require.True(t, reserved)
		require.True(t, cache.AddWithReservation(entry, entry.Size()))
	}

	var wg sync.WaitGroup

	// Concurrent reads
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				cache.Get(fmt.Sprintf("blob%d", id))
			}
		}(i)
	}

	// Concurrent writes
	for i := 10; i < 20; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			entry := &MemoryEntry{
				Name:      fmt.Sprintf("blob%d", id),
				Data:      make([]byte, 100),
				CreatedAt: time.Now(),
			}
			reserved := cache.TryReserve(entry.Size())
			if reserved {
				cache.AddWithReservation(entry, entry.Size())
			}
		}(i)
	}

	// Concurrent removes
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cache.Remove(fmt.Sprintf("blob%d", id))
		}(i)
	}

	wg.Wait()
	// No race conditions, test passes
}

func TestBlobMemoryCache_SizeAndTotalBytes(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 5000},
		tally.NoopScope,
	)

	entries := []*MemoryEntry{
		{Name: "blob1", Data: make([]byte, 100), CreatedAt: time.Now()},
		{Name: "blob2", Data: make([]byte, 200), CreatedAt: time.Now()},
		{Name: "blob3", Data: make([]byte, 300), CreatedAt: time.Now()},
	}

	for _, entry := range entries {
		reserved := cache.TryReserve(entry.Size())
		require.True(t, reserved)
		require.True(t, cache.AddWithReservation(entry, entry.Size()))
	}

	assert.Equal(t, 3, cache.NumEntries())
	assert.Equal(t, uint64(600), cache.TotalBytes())

	cache.Remove("blob2")

	assert.Equal(t, 2, cache.NumEntries())
	assert.Equal(t, uint64(400), cache.TotalBytes())
}

func TestBlobMemoryCache_TryReserve_ReserveFailedCounter(t *testing.T) {
	tests := []struct {
		name              string
		maxSize           uint64
		firstReserveSize  uint64
		secondReserveSize uint64
		expectMetrics     bool
	}{
		{
			name:              "emits reserve_failed when capacity exceeded",
			maxSize:           1000,
			firstReserveSize:  800,
			secondReserveSize: 300,
			expectMetrics:     true,
		},
		{
			name:              "does not emit reserve_failed when within capacity",
			maxSize:           1000,
			firstReserveSize:  500,
			secondReserveSize: 400,
			expectMetrics:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			testScope := tally.NewTestScope("test", nil)
			cache := NewBlobMemoryCache(
				BlobMemoryCacheConfig{MaxSize: tt.maxSize},
				testScope,
			)

			cache.TryReserve(tt.firstReserveSize)
			cache.TryReserve(tt.secondReserveSize)

			snapshot := testScope.Snapshot()
			counters := snapshot.Counters()
			reserveFailedCounter, exists := counters["test.blob_memory_cache.reserve_failure+"]
			if !tt.expectMetrics {
				assert.False(t, exists)
			} else {
				require.True(t, exists, "reserve_failed counter should exist when failures occur")
				assert.Equal(t, int64(1), reserveFailedCounter.Value())
			}
		})
	}
}

func TestBlobMemoryCache_Remove_NoUnderFlow(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 1000},
		tally.NoopScope,
	)

	reserved := cache.TryReserve(500)
	require.True(t, reserved)
	entry := &MemoryEntry{
		Name:      "blob1",
		Data:      make([]byte, 500),
		CreatedAt: time.Now(),
	}

	require.True(t, cache.AddWithReservation(entry, 500))
	require.True(t, cache.TryReserve(100))
	cache.Remove("blob1")

	assert.Equal(t, 0, cache.NumEntries())
	assert.Equal(t, uint64(100), cache.TotalBytes())
	cache.ReleaseReservation(100)
	assert.Equal(t, uint64(0), cache.TotalBytes())
}

func TestBlobMemoryCache_AddWithReservation_Accounting(t *testing.T) {
	type setupEntry struct {
		name string
		size uint64
	}
	tests := []struct {
		name             string
		maxSize          uint64
		setup            []setupEntry
		reservedSize     uint64
		actualSize       uint64
		nilEntry         bool
		extraReservation uint64
		removeNames      []string
		wantAdded        bool
		wantEntries      int
		wantTotal        uint64
		wantAfterRemove  uint64
		wantFinalTotal   uint64
	}{
		{
			name:            "actual equals reservation",
			maxSize:         100,
			reservedSize:    40,
			actualSize:      40,
			removeNames:     []string{"blob"},
			wantAdded:       true,
			wantEntries:     1,
			wantTotal:       40,
			wantAfterRemove: 0,
			wantFinalTotal:  0,
		},
		{
			name:            "actual exceeds reservation and fits",
			maxSize:         100,
			reservedSize:    40,
			actualSize:      60,
			removeNames:     []string{"blob"},
			wantAdded:       true,
			wantEntries:     1,
			wantTotal:       60,
			wantAfterRemove: 0,
			wantFinalTotal:  0,
		},
		{
			name:           "actual exceeds max size",
			maxSize:        100,
			reservedSize:   80,
			actualSize:     120,
			removeNames:    []string{"blob"},
			wantAdded:      false,
			wantEntries:    0,
			wantTotal:      0,
			wantFinalTotal: 0,
		},
		{
			name:            "actual is below reservation",
			maxSize:         100,
			reservedSize:    60,
			actualSize:      40,
			removeNames:     []string{"blob"},
			wantAdded:       true,
			wantEntries:     1,
			wantTotal:       40,
			wantAfterRemove: 0,
			wantFinalTotal:  0,
		},
		{
			name:    "duplicate consumes attempted reservation",
			maxSize: 100,
			setup: []setupEntry{
				{name: "blob", size: 20},
			},
			reservedSize:    10,
			actualSize:      10,
			removeNames:     []string{"blob"},
			wantAdded:       false,
			wantEntries:     1,
			wantTotal:       20,
			wantAfterRemove: 0,
			wantFinalTotal:  0,
		},
		{
			name:             "remove preserves another reservation",
			maxSize:          100,
			reservedSize:     40,
			actualSize:       40,
			extraReservation: 20,
			removeNames:      []string{"blob"},
			wantAdded:        true,
			wantEntries:      1,
			wantTotal:        60,
			wantAfterRemove:  20,
			wantFinalTotal:   0,
		},
		{
			name:    "remove batch preserves another reservation",
			maxSize: 100,
			setup: []setupEntry{
				{name: "other", size: 20},
			},
			reservedSize:     30,
			actualSize:       30,
			extraReservation: 25,
			removeNames:      []string{"other", "blob"},
			wantAdded:        true,
			wantEntries:      2,
			wantTotal:        75,
			wantAfterRemove:  25,
			wantFinalTotal:   0,
		},
		{
			name:           "nil entry consumes reservation",
			maxSize:        100,
			reservedSize:   10,
			nilEntry:       true,
			wantAdded:      false,
			wantEntries:    0,
			wantTotal:      0,
			wantFinalTotal: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := NewBlobMemoryCache(
				BlobMemoryCacheConfig{MaxSize: tt.maxSize},
				tally.NoopScope,
			)

			for _, entry := range tt.setup {
				require.True(t, cache.TryReserve(entry.size))
				require.True(t, cache.AddWithReservation(&MemoryEntry{
					Name: entry.name,
					Data: make([]byte, entry.size),
				}, entry.size))
			}

			require.True(t, cache.TryReserve(tt.reservedSize))
			var entry *MemoryEntry
			if !tt.nilEntry {
				entry = &MemoryEntry{Name: "blob", Data: make([]byte, tt.actualSize)}
			}
			assert.Equal(t, tt.wantAdded, cache.AddWithReservation(entry, tt.reservedSize))
			if tt.extraReservation > 0 {
				require.True(t, cache.TryReserve(tt.extraReservation))
			}

			assert.Equal(t, tt.wantEntries, cache.NumEntries())
			assert.Equal(t, tt.wantTotal, cache.TotalBytes())
			if len(tt.removeNames) > 0 {
				cache.RemoveBatch(tt.removeNames)
				assert.Equal(t, tt.wantAfterRemove, cache.TotalBytes())
			}
			if tt.extraReservation > 0 {
				cache.ReleaseReservation(tt.extraReservation)
			}
			assert.Equal(t, tt.wantFinalTotal, cache.TotalBytes())
		})
	}
}

func TestBlobMemoryCache_ReleaseReservation_InvalidSize(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 100},
		tally.NoopScope,
	)

	require.True(t, cache.TryReserve(50))
	cache.ReleaseReservation(100)
	assert.Equal(t, uint64(50), cache.TotalBytes())

	entry := &MemoryEntry{Name: "still-reserved", Data: make([]byte, 40)}
	require.True(t, cache.AddWithReservation(entry, 50))
	assert.Equal(t, uint64(40), cache.TotalBytes())
}

func TestBlobMemoryCache_TryReserve_MaxUint64(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: math.MaxUint64},
		tally.NoopScope,
	)

	require.True(t, cache.TryReserve(math.MaxUint64))
	assert.False(t, cache.TryReserve(1))
	assert.Equal(t, uint64(math.MaxUint64), cache.TotalBytes())
	cache.ReleaseReservation(math.MaxUint64)
	assert.Equal(t, uint64(0), cache.TotalBytes())
}

func TestBlobMemoryCache_TotalSizeGauge(t *testing.T) {
	scope := tally.NewTestScope("test", nil)
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 100},
		scope,
	)
	assertGauge := func(expected float64) {
		gauge, ok := scope.Snapshot().Gauges()["test.blob_memory_cache.total_size_bytes+"]
		require.True(t, ok)
		assert.Equal(t, expected, gauge.Value())
	}

	require.True(t, cache.TryReserve(10))
	assertGauge(10)

	entry := &MemoryEntry{Name: "reserved", Data: make([]byte, 5)}
	require.True(t, cache.AddWithReservation(entry, 10))
	assertGauge(5)

	require.True(t, cache.TryReserve(5))
	assertGauge(10)
	cache.Remove(entry.Name)
	assertGauge(5)
	cache.ReleaseReservation(5)
	assertGauge(0)

	entry = &MemoryEntry{Name: "direct", Data: make([]byte, 5)}
	require.True(t, cache.Add(entry))
	assertGauge(5)
	cache.RemoveBatch([]string{entry.Name})
	assertGauge(0)
}

func TestBlobMemoryCache_ConcurrentSameDigestReservations(t *testing.T) {
	cache := NewBlobMemoryCache(
		BlobMemoryCacheConfig{MaxSize: 100},
		tally.NoopScope,
	)

	require.True(t, cache.TryReserve(20))
	require.True(t, cache.TryReserve(30))

	start := make(chan struct{})
	ready := make(chan struct{}, 2)
	results := make(chan bool, 2)
	for _, reservedSize := range []uint64{20, 30} {
		go func(reservedSize uint64) {
			ready <- struct{}{}
			<-start
			results <- cache.AddWithReservation(&MemoryEntry{
				Name: "same-digest",
				Data: make([]byte, 40),
			}, reservedSize)
		}(reservedSize)
	}

	<-ready
	<-ready
	close(start)
	first, second := <-results, <-results
	assert.NotEqual(t, first, second)
	assert.Equal(t, uint64(40), cache.TotalBytes())
	assert.Equal(t, 1, cache.NumEntries())
	cache.Remove("same-digest")
	assert.Equal(t, uint64(0), cache.TotalBytes())
}
