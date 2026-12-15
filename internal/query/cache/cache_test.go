package cache

import (
	"testing"
	"time"
)

func TestCacheBoundsBytesItemsAndIdle(t *testing.T) {
	cache := New[string, string](2, 6, time.Minute)
	now := time.Unix(10, 0)
	cache.now = func() time.Time { return now }
	cache.Put("a", "A", 3)
	cache.Put("b", "B", 3)
	if value, ok := cache.Get("a"); !ok || value != "A" {
		t.Fatalf("get a = %q %v", value, ok)
	}
	cache.Put("c", "C", 3)
	if _, ok := cache.Get("b"); ok {
		t.Fatal("least recently used entry was retained")
	}
	stats := cache.Statistics()
	if stats.Entries != 2 || stats.RetainedBytes != 6 || stats.Evictions != 1 || stats.Hits != 1 || stats.Misses != 1 {
		t.Fatalf("unexpected statistics: %+v", stats)
	}
	now = now.Add(2 * time.Minute)
	stats = cache.Statistics()
	if stats.Entries != 0 || stats.RetainedBytes != 0 || stats.Evictions != 3 {
		t.Fatalf("idle expiry statistics: %+v", stats)
	}
}

func TestCacheRejectsOversizedEntriesWithoutRetainingValues(t *testing.T) {
	cache := New[string, string](1, 4, time.Minute)
	if cache.Put("secret", "value", 5) {
		t.Fatal("oversized entry was accepted")
	}
	if stats := cache.Statistics(); stats.Entries != 0 || stats.RetainedBytes != 0 {
		t.Fatalf("unexpected retained state: %+v", stats)
	}
}
