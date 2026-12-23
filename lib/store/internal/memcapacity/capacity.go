// Package memcapacity sizes blob caches once, at store startup.
package memcapacity

import (
	"errors"
	"math"
	"runtime/debug"

	"github.com/KimMachineGun/automemlimit/memlimit"
	"github.com/uber/kraken/utils/log"
	"github.com/uber/kraken/utils/memsize"
)

// Resolve keeps byte overrides in configs that extend percentage-based defaults.
// A zero goLimit uses the current runtime limit without changing GC settings.
func Resolve(bytes uint64, percent int, goLimit int64) (uint64, error) {
	if bytes != 0 || percent == 0 {
		return bytes, nil
	}
	if percent < 1 || percent > 100 {
		return 0, errors.New("capacity_percent must be between 1 and 100")
	}
	if goLimit == 0 {
		goLimit = debug.SetMemoryLimit(-1)
	}
	limit, err := memlimit.FromCgroup()
	if err != nil {
		limit = 0
	}
	return calculate(percent, goLimit, limit)
}

func calculate(percent int, goLimit int64, limit uint64) (uint64, error) {
	if goLimit > 0 && goLimit < math.MaxInt64 && (limit == 0 || uint64(goLimit) < limit) {
		limit = uint64(goLimit)
	}
	if limit == 0 {
		// A container without a visible limit may share the host with other
		// workloads. Preserve the old origin default rather than sizing off RAM.
		log.Warn("No finite memory limit detected. Using a 1 MiB blob cache.")
		return memsize.MB, nil
	}
	// Split the product to avoid overflowing on large limits.
	p := uint64(percent)
	size := limit/100*p + limit%100*p/100
	if size == 0 {
		return 0, errors.New("capacity_percent yields a cache smaller than one byte")
	}
	return size, nil
}
