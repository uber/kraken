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
package diskspaceutil

import (
	"syscall"
)

// Assumes the cache directories are on the same partition as "/".
const path = "/"

// Disk size and usage info
type UsageInfo struct {
	Util       int
	TotalBytes uint64
	UsedBytes  uint64
	FreeBytes  uint64
}

// Get disk size and usage info.
func Usage() (UsageInfo, error) {
	fs := syscall.Statfs_t{}
	err := syscall.Statfs(path, &fs)
	if err != nil {
		return UsageInfo{}, err
	}

	return newUsageInfo(uint64(fs.Bsize), fs.Blocks, fs.Bfree, fs.Bavail), nil
}

func newUsageInfo(blockSize, blocks, freeBlocks, availBlocks uint64) UsageInfo {
	used := (blocks - freeBlocks) * blockSize
	avail := availBlocks * blockSize
	usable := used + avail

	var util int
	if usable > 0 {
		util = int((used*100 + usable - 1) / usable)
	}
	return UsageInfo{
		Util:       util,
		TotalBytes: blocks * blockSize,
		FreeBytes:  avail,
		UsedBytes:  used,
	}
}
