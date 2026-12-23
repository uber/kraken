package memcapacity

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/kraken/utils/memsize"
)

func TestCalculate(t *testing.T) {
	for _, tc := range []struct {
		name    string
		percent int
		goLimit int64
		cgroup  uint64
		want    uint64
	}{
		{"container only", 80, math.MaxInt64, 1000, 800},
		{"runtime only", 25, 1000, 0, 250},
		{"container smaller", 80, 2000, 1000, 800},
		{"runtime smaller", 80, 1000, 2000, 800},
		{"no finite limit", 80, math.MaxInt64, 0, memsize.MB},
		{"round down", 80, 1019, 0, 815},
		{"large limit", 100, math.MaxInt64 - 1, 0, math.MaxInt64 - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			size, err := calculate(tc.percent, tc.goLimit, tc.cgroup)
			require.NoError(t, err)
			require.Equal(t, tc.want, size)
		})
	}
	_, err := calculate(1, 99, 0)
	require.Error(t, err)
}

func TestResolve(t *testing.T) {
	size, err := Resolve(1024, 80, 10000)
	require.NoError(t, err)
	require.Equal(t, uint64(1024), size)
	for _, p := range []int{-1, 101} {
		_, err := Resolve(0, p, 10000)
		require.ErrorContains(t, err, "capacity_percent")
	}
}
