package diskspaceutil

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUsage(t *testing.T) {
	require := require.New(t)
	usage, err := Usage()
	require.NoError(err)

	require.True(usage.TotalBytes > 0)
	require.True(usage.FreeBytes > 0)
	require.True(usage.UsedBytes > 0)
	require.True(usage.Util > 0)
}

func TestNewUsageInfo(t *testing.T) {
	const blockSize = 4096

	for name, tt := range map[string]struct {
		giveBlocks      uint64
		giveFreeBlocks  uint64
		giveAvailBlocks uint64
		want            UsageInfo
	}{
		"no reserved blocks": {
			giveBlocks:      1000,
			giveFreeBlocks:  400,
			giveAvailBlocks: 400,
			want: UsageInfo{
				Util:       60,
				TotalBytes: 1000 * blockSize,
				UsedBytes:  600 * blockSize,
				FreeBytes:  400 * blockSize,
			},
		},
		"reserved blocks are excluded from util but not from the total": {
			giveBlocks:      1000,
			giveFreeBlocks:  100,
			giveAvailBlocks: 50,
			want: UsageInfo{
				Util:       95,
				TotalBytes: 1000 * blockSize,
				UsedBytes:  900 * blockSize,
				FreeBytes:  50 * blockSize,
			},
		},
		"nothing available to unprivileged processes is fully used": {
			giveBlocks:      1000,
			giveFreeBlocks:  50,
			giveAvailBlocks: 0,
			want: UsageInfo{
				Util:       100,
				TotalBytes: 1000 * blockSize,
				UsedBytes:  950 * blockSize,
				FreeBytes:  0,
			},
		},
		"util is rounded up": {
			giveBlocks:      1000,
			giveFreeBlocks:  251,
			giveAvailBlocks: 251,
			want: UsageInfo{
				Util:       75, // 74.9%
				TotalBytes: 1000 * blockSize,
				UsedBytes:  749 * blockSize,
				FreeBytes:  251 * blockSize,
			},
		},
		"empty filesystem reports no usage": {
			want: UsageInfo{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			got := newUsageInfo(blockSize, tt.giveBlocks, tt.giveFreeBlocks, tt.giveAvailBlocks)
			require.Equal(t, tt.want, got)
		})
	}
}
