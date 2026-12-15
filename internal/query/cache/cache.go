// Package cache implements a bounded daemon-local retained-byte-aware LRU for
// side-effect-free query plan templates. It is neither persisted nor replicated.
package cache

import (
	"container/list"
	"sync"
	"time"
)

type Statistics struct {
	Hits          uint64
	Misses        uint64
	Evictions     uint64
	Entries       uint64
	RetainedBytes uint64
}

type entry[K comparable, V any] struct {
	key        K
	value      V
	bytes      uint64
	lastAccess time.Time
}

type Cache[K comparable, V any] struct {
	mu       sync.Mutex
	entries  map[K]*list.Element
	lru      *list.List
	maxItems int
	maxBytes uint64
	idle     time.Duration
	stats    Statistics
	now      func() time.Time
}

func New[K comparable, V any](maxItems int, maxBytes uint64, idle time.Duration) *Cache[K, V] {
	if maxItems <= 0 {
		maxItems = 4096
	}
	if maxBytes == 0 {
		maxBytes = 64 << 20
	}
	if idle <= 0 {
		idle = 15 * time.Minute
	}
	return &Cache[K, V]{entries: make(map[K]*list.Element), lru: list.New(), maxItems: maxItems, maxBytes: maxBytes, idle: idle, now: time.Now}
}

func (c *Cache[K, V]) Get(key K) (V, bool) {
	var zero V
	if c == nil {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.expireIdle(now)
	element := c.entries[key]
	if element == nil {
		c.stats.Misses++
		return zero, false
	}
	item := element.Value.(*entry[K, V])
	item.lastAccess = now
	c.lru.MoveToFront(element)
	c.stats.Hits++
	return item.value, true
}

func (c *Cache[K, V]) Put(key K, value V, retainedBytes uint64) bool {
	if c == nil || retainedBytes == 0 || retainedBytes > c.maxBytes {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	c.expireIdle(now)
	if existing := c.entries[key]; existing != nil {
		item := existing.Value.(*entry[K, V])
		c.stats.RetainedBytes -= item.bytes
		item.value, item.bytes, item.lastAccess = value, retainedBytes, now
		c.stats.RetainedBytes += retainedBytes
		c.lru.MoveToFront(existing)
	} else {
		item := &entry[K, V]{key: key, value: value, bytes: retainedBytes, lastAccess: now}
		c.entries[key] = c.lru.PushFront(item)
		c.stats.Entries++
		c.stats.RetainedBytes += retainedBytes
	}
	for len(c.entries) > c.maxItems || c.stats.RetainedBytes > c.maxBytes {
		c.evictOldest()
	}
	return true
}

func (c *Cache[K, V]) Delete(key K) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if element := c.entries[key]; element != nil {
		item := element.Value.(*entry[K, V])
		delete(c.entries, key)
		c.lru.Remove(element)
		c.stats.Entries--
		c.stats.RetainedBytes -= item.bytes
	}
}

func (c *Cache[K, V]) Statistics() Statistics {
	if c == nil {
		return Statistics{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.expireIdle(c.now())
	return c.stats
}

func (c *Cache[K, V]) expireIdle(now time.Time) {
	for {
		oldest := c.lru.Back()
		if oldest == nil || now.Sub(oldest.Value.(*entry[K, V]).lastAccess) < c.idle {
			return
		}
		c.evictOldest()
	}
}

func (c *Cache[K, V]) evictOldest() {
	oldest := c.lru.Back()
	if oldest == nil {
		return
	}
	item := oldest.Value.(*entry[K, V])
	delete(c.entries, item.key)
	c.lru.Remove(oldest)
	c.stats.Entries--
	c.stats.RetainedBytes -= item.bytes
	c.stats.Evictions++
}
