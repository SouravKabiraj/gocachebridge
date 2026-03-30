package cachebridge

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

// ─── Mock value type ──────────────────────────────────────────────────────────

type item struct {
	ID      string
	Payload string
	Ver     int64
}

func (i item) GetVersion() int64 { return i.Ver }
func (i item) WithVersion(v int64) Versioned {
	i.Ver = v
	return i
}

// ─── In-memory DB adapter ─────────────────────────────────────────────────────

type memDB struct {
	mu   sync.Mutex
	data map[string]item
}

func newMemDB() *memDB { return &memDB{data: map[string]item{}} }

func (m *memDB) Get(_ context.Context, key string) (item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	if !ok {
		return item{}, ErrNotFound
	}
	return v, nil
}

func (m *memDB) Create(_ context.Context, key string, value item) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	value.Ver = 1
	m.data[key] = value
	return nil
}

func (m *memDB) CompareAndSwap(_ context.Context, key string, value item, oldVersion int64) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, ok := m.data[key]
	if !ok {
		return 0, ErrNotFound
	}
	if cur.Ver != oldVersion {
		return 0, ErrVersionConflict
	}
	newVer := oldVersion + 1
	value.Ver = newVer
	m.data[key] = value
	return newVer, nil
}

func (m *memDB) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, key)
	return nil
}

// ─── In-memory cache adapter ──────────────────────────────────────────────────

type memCache struct {
	mu   sync.Mutex
	data map[string]item
}

func newMemCache() *memCache { return &memCache{data: map[string]item{}} }

func (c *memCache) Get(_ context.Context, key string) (item, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.data[key]
	return v, ok, nil
}

func (c *memCache) Set(_ context.Context, key string, value item) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.data[key] = value
	return nil
}

func (c *memCache) CompareAndSwap(_ context.Context, key string, value item) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	cur, ok := c.data[key]
	if ok && cur.Ver >= value.Ver {
		return false, nil // skip: cache already has newer
	}
	c.data[key] = value
	return true, nil
}

func (c *memCache) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.data, key)
	return nil
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func newStore(t *testing.T) (*Store[string, item], *memDB, *memCache) {
	t.Helper()
	db := newMemDB()
	cache := newMemCache()
	store := New(StoreConfig[string, item]{
		DB:    db,
		Cache: cache,
	})
	return store, db, cache
}

// ─── Tests ────────────────────────────────────────────────────────────────────

func TestCreateAndGet_CacheHit(t *testing.T) {
	store, _, cache := newStore(t)
	ctx := context.Background()

	if err := store.Create(ctx, "k1", item{ID: "k1", Payload: "hello"}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	got, err := store.Get(ctx, "k1")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Payload != "hello" {
		t.Errorf("payload mismatch: got %q", got.Payload)
	}
	if got.Ver != 1 {
		t.Errorf("version mismatch: got %d", got.Ver)
	}

	cached, hit, _ := cache.Get(ctx, "k1")
	if !hit || cached.Payload != "hello" {
		t.Error("expected cache hit with correct payload")
	}
}

func TestGet_CacheMissFallsToDB(t *testing.T) {
	_, db, _ := newStore(t)
	ctx := context.Background()

	_ = db.Create(ctx, "k2", item{ID: "k2", Payload: "world"})

	var missCount int32
	storeWithHook := New(StoreConfig[string, item]{
		DB:    db,
		Cache: newMemCache(),
		Hooks: Hooks[string]{
			OnCacheMiss: func(_ context.Context, _ string) { atomic.AddInt32(&missCount, 1) },
		},
	})

	got, err := storeWithHook.Get(ctx, "k2")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Payload != "world" {
		t.Errorf("payload mismatch: got %q", got.Payload)
	}
	if atomic.LoadInt32(&missCount) != 1 {
		t.Error("expected one cache miss")
	}
}

func TestGet_NotFound(t *testing.T) {
	store, _, _ := newStore(t)
	_, err := store.Get(context.Background(), "missing")
	if !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestUpdate_OptimisticLock(t *testing.T) {
	store, _, _ := newStore(t)
	ctx := context.Background()

	_ = store.Create(ctx, "k3", item{ID: "k3", Payload: "v1"})

	updated, err := store.Update(ctx, "k3", item{ID: "k3", Payload: "v2", Ver: 1})
	if err != nil {
		t.Fatalf("Update v1→v2: %v", err)
	}
	if updated.Ver != 2 || updated.Payload != "v2" {
		t.Errorf("unexpected update result: %+v", updated)
	}

	_, err = store.Update(ctx, "k3", item{ID: "k3", Payload: "v3", Ver: 1})
	if !errors.Is(err, ErrVersionConflict) {
		t.Errorf("expected ErrVersionConflict, got %v", err)
	}
}

func TestUpdate_CacheCASSkipStale(t *testing.T) {
	store, _, cache := newStore(t)
	ctx := context.Background()

	_ = store.Create(ctx, "k4", item{ID: "k4", Payload: "v1"})

	// Manually inject a future version into cache to simulate a later writer.
	_ = cache.Set(ctx, "k4", item{ID: "k4", Payload: "future", Ver: 99})

	_, err := store.Update(ctx, "k4", item{ID: "k4", Payload: "v2", Ver: 1})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}

	// Cache should still hold the future version (CAS was skipped).
	cached, hit, _ := cache.Get(ctx, "k4")
	if !hit {
		t.Fatal("expected cache hit")
	}
	if cached.Ver != 99 {
		t.Errorf("expected cache to retain future version 99, got %d", cached.Ver)
	}
}

func TestDelete(t *testing.T) {
	store, db, cache := newStore(t)
	ctx := context.Background()

	_ = store.Create(ctx, "k5", item{ID: "k5", Payload: "bye"})
	if err := store.Delete(ctx, "k5"); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if _, err := db.Get(ctx, "k5"); !errors.Is(err, ErrNotFound) {
		t.Error("expected DB to be empty after delete")
	}
	if _, hit, _ := cache.Get(ctx, "k5"); hit {
		t.Error("expected cache to be empty after delete")
	}
}

func TestConcurrentUpdates_OnlyOneWins(t *testing.T) {
	store, _, _ := newStore(t)
	ctx := context.Background()

	_ = store.Create(ctx, "k6", item{ID: "k6", Payload: "original"})

	var wg sync.WaitGroup
	var wins, conflicts int32

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := store.Update(ctx, "k6", item{ID: "k6", Payload: "raced", Ver: 1})
			if err == nil {
				atomic.AddInt32(&wins, 1)
			} else if errors.Is(err, ErrVersionConflict) {
				atomic.AddInt32(&conflicts, 1)
			}
		}()
	}
	wg.Wait()

	if wins != 1 {
		t.Errorf("expected exactly 1 winner, got %d", wins)
	}
	if conflicts != 9 {
		t.Errorf("expected 9 conflicts, got %d", conflicts)
	}
}
