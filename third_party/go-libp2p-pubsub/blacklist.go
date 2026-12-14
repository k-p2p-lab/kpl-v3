package pubsub

import (
	"maps"
	"sync"
	"time"

	"github.com/libp2p/go-libp2p/core/peer"
)

// Blacklist is an interface for peer blacklisting.
type Blacklist interface {
	Add(peer.ID) bool
	Contains(peer.ID) bool
}

// MapBlacklist is a plain map for callers that serialize access themselves.
// Use NewMapBlacklist when sharing a blacklist with PubSub.
type MapBlacklist map[peer.ID]struct{}

type lockedMapBlacklist struct {
	mu      sync.RWMutex
	entries MapBlacklist
}

// NewMapBlacklist creates a map-backed blacklist safe for concurrent use.
func NewMapBlacklist() Blacklist {
	return &lockedMapBlacklist{entries: make(MapBlacklist)}
}

func (b *lockedMapBlacklist) Add(p peer.ID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.entries.Add(p)
}

func (b *lockedMapBlacklist) Contains(p peer.ID) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.entries.Contains(p)
}

func (b MapBlacklist) Add(p peer.ID) bool {
	b[p] = struct{}{}
	return true
}

func (b MapBlacklist) Contains(p peer.ID) bool {
	_, ok := b[p]
	return ok
}

// TimeCachedBlacklist expires entries relative to their first insertion.
type TimeCachedBlacklist struct {
	mu        sync.Mutex
	entries   map[peer.ID]time.Time
	ttl       time.Duration
	nextSweep time.Time
}

// NewTimeCachedBlacklist creates a concurrent blacklist with the given expiry.
func NewTimeCachedBlacklist(expiry time.Duration) (Blacklist, error) {
	return &TimeCachedBlacklist{entries: make(map[peer.ID]time.Time), ttl: expiry}, nil
}

// The public Blacklist interface has no shutdown hook. Sweep other expired
// entries on access instead of retaining a cleanup goroutine per blacklist.
func (b *TimeCachedBlacklist) containsLocked(p peer.ID, now time.Time) bool {
	if !now.Before(b.nextSweep) {
		b.nextSweep = now.Add(time.Minute)
		maps.DeleteFunc(b.entries, func(_ peer.ID, until time.Time) bool {
			return !now.Before(until)
		})
	}
	until, ok := b.entries[p]
	if ok && !now.Before(until) {
		delete(b.entries, p)
		return false
	}
	return ok
}

// Add reports whether this insertion started a new expiry period.
func (b *TimeCachedBlacklist) Add(p peer.ID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	if b.containsLocked(p, now) {
		return false
	}
	b.entries[p] = now.Add(b.ttl)
	return true
}

func (b *TimeCachedBlacklist) Contains(p peer.ID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.containsLocked(p, time.Now())
}
