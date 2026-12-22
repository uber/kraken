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
	"fmt"
	"net"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/uber/kraken/utils/dedup"
	"github.com/uber/kraken/utils/log"
	"github.com/uber/kraken/utils/stringset"

	"github.com/andres-erbsen/clock"
)

// List defines a list of addresses which is subject to change.
type List interface {
	Resolve() stringset.Set
}

type list struct {
	resolver resolver

	snapshotTrap *dedup.IntervalTrap

	mu       sync.RWMutex
	snapshot stringset.Set
}

// New creates a new List.
//
// An error is returned if a DNS record is supplied and resolves to an empty list
// of addresses.
//
// If List is backed by DNS, it will be periodically refreshed (defined by TTL
// in config). If, after construction, there is an error resolving DNS, the
// latest successful snapshot is used. As such, Resolve never returns an empty
// set.
func New(config Config) (List, error) {
	config.applyDefaults()

	resolver, err := config.getResolver()
	if err != nil {
		return nil, fmt.Errorf("invalid config: %s", err)
	}

	l := &list{resolver: resolver}
	l.snapshotTrap = dedup.NewIntervalTrap(config.TTL, clock.New(), &snapshotTask{l})

	if err := l.takeSnapshot(); err != nil {
		// Fail fast if a snapshot cannot be initialized.
		return nil, err
	}
	return l, nil
}

func (l *list) Resolve() stringset.Set {
	l.snapshotTrap.Trap()

	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.snapshot.Copy()
}

type snapshotTask struct {
	list *list
}

func (t *snapshotTask) Run() {
	if err := t.list.takeSnapshot(); err != nil {
		log.With("source", t.list.resolver).Errorf("Error taking hostlist snapshot: %s", err)
	}
}

func (l *list) takeSnapshot() error {
	snapshot, err := l.resolver.resolve()
	if err != nil {
		return err
	}
	l.mu.Lock()
	l.snapshot = snapshot
	l.mu.Unlock()
	return nil
}

type nonLocalList struct {
	list       List
	localAddrs stringset.Set
}

// StripLocal wraps a List and filters out the local machine, if present. The
// local machine is identified by both its hostname and ip addresses,
// concatenated with port.
//
// If the local machine is the only member of list, then Resolve returns an empty
// set.
func StripLocal(list List, port int) (List, error) {
	localNames, err := getLocalNames()
	if err != nil {
		return nil, fmt.Errorf("get local names: %s", err)
	}
	localAddrs, err := attachPortIfMissing(localNames, port)
	if err != nil {
		return nil, fmt.Errorf("attach port to local names: %s", err)
	}
	return &nonLocalList{list, localAddrs}, nil
}

func (l *nonLocalList) Resolve() stringset.Set {
	return l.list.Resolve().Sub(l.localAddrs)
}

func getLocalNames() (stringset.Set, error) {
	result := make(stringset.Set)

	// Add all local IP addresses.
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil, fmt.Errorf("interfaces: %s", err)
	}
	for _, i := range ifaces {
		addrs, err := i.Addrs()
		if err != nil {
			return nil, fmt.Errorf("addrs of %v: %s", i, err)
		}
		for _, addr := range addrs {
			var ip net.IP
			switch a := addr.(type) {
			case *net.IPNet:
				ip = a.IP
			case *net.IPAddr:
				ip = a.IP
			}
			if ip == nil {
				continue
			}
			// String prints IPv4 addresses in dotted form regardless of
			// their length, and IPv6 addresses in the form DNS lookups
			// return them.
			result.Add(ip.String())
		}
	}

	// Add local hostname just to be safe.
	hostname, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("hostname: %s", err)
	}
	result.Add(hostname)

	return result, nil
}

// attachPortIfMissing attaches port to all names which do not already have a
// port. IPv6 addresses are returned in "[ip]:port" format.
func attachPortIfMissing(names stringset.Set, port int) (stringset.Set, error) {
	result := make(stringset.Set)
	for name := range names {
		addr, err := attachPort(name, port)
		if err != nil {
			return nil, err
		}
		result.Add(addr)
	}
	return result, nil
}

func attachPort(name string, port int) (string, error) {
	if _, _, err := net.SplitHostPort(name); err == nil {
		// No-op, name is already in "host:port" or "[ipv6]:port" format.
		return name, nil
	}
	host := strings.TrimSuffix(strings.TrimPrefix(name, "["), "]")
	if strings.Contains(host, ":") {
		// The only names which may contain colons are IPv6 addresses, as
		// returned by DNS lookups.
		if _, err := netip.ParseAddr(host); err != nil {
			return "", fmt.Errorf(
				"invalid name format: %s, expected 'host', 'ip' or 'host:port'", name)
		}
	}
	return net.JoinHostPort(host, strconv.Itoa(port)), nil
}
