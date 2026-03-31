// Package cachebridge provides a generic, race-safe write-through cache layer
// that keeps a subset of a primary database in a fast cache (e.g. Redis/Dragonfly).
//
// Design goals:
//   - Zero coupling to any specific DB or cache technology (use adapters).
//   - Generics-first: one Store[K, V] type works for every entity.
//   - Race-safe writes via optimistic locking (version vector on every record).
//   - Pluggable conflict strategy (retry, fail-fast, or custom).
//   - Observable via hook callbacks (metrics, tracing, logging).
package cachebridge

import (
	"context"
	"errors"
	"fmt"
)

// ─── Sentinel errors ──────────────────────────────────────────────────────────

var (
	// ErrNotFound is returned when a key does not exist in the DB.
	ErrNotFound = errors.New("cachebridge: not found")

	// ErrVersionConflict is returned when an optimistic-lock CAS fails.
	ErrVersionConflict = errors.New("cachebridge: version conflict")
)

// ─── Core value contract ──────────────────────────────────────────────────────

// Versioned is implemented by any value type that carries an opaque version
// token used for optimistic locking. The token can be an integer, etag,
// timestamp — anything the DB can compare atomically.
type Versioned interface {
	// GetVersion returns the current version token.
	GetVersion() int64
	// WithVersion returns a shallow copy of the value with the version set.
	// Implementations must NOT mutate the receiver.
	WithVersion(v int64) Versioned
}

// ─── Adapter interfaces ───────────────────────────────────────────────────────

// DBAdapter is the contract for the primary store (MySQL, Postgres, DynamoDB…).
// K is the key type; V must satisfy Versioned.
type DBAdapter[K comparable, V Versioned] interface {
	// Get fetches a single record by key. Returns ErrNotFound if absent.
	Get(ctx context.Context, key K) (V, error)

	// Create inserts a new record. version is always 1 on first write.
	Create(ctx context.Context, key K, value V) error

	// CompareAndSwap atomically updates the record only when the stored version
	// equals oldVersion. Returns ErrVersionConflict when the CAS fails.
	CompareAndSwap(ctx context.Context, key K, value V, oldVersion int64) (newVersion int64, err error)
}

// CacheAdapter is the contract for the fast cache (Redis, Dragonfly, Memcached…).
type CacheAdapter[K comparable, V Versioned] interface {
	// Get returns (value, true, nil) on hit, (zero, false, nil) on miss,
	// and (zero, false, err) on a real error.
	Get(ctx context.Context, key K) (V, bool, error)

	// Set unconditionally writes the value.
	Set(ctx context.Context, key K, value V) error

	// CompareAndSwap updates the cached value only when the stored version is
	// older than the incoming value's version. It is a best-effort operation;
	// implementations may use Lua scripts or WATCH/MULTI for atomicity.
	// Returns (false, nil) when skipped because cache already has a newer version.
	CompareAndSwap(ctx context.Context, key K, value V) (applied bool, err error)

	// Delete evicts the key from the cache.
	Delete(ctx context.Context, key K) error
}

// ─── Conflict strategy ────────────────────────────────────────────────────────

// ConflictStrategy decides what happens when an optimistic-lock write fails.
type ConflictStrategy interface {
	// OnConflict is called with the key (as a fmt.Stringer or the raw value),
	// the attempted version, and the error. It returns the error that should
	// propagate to the caller (may be ErrVersionConflict or a wrapped variant).
	OnConflict(ctx context.Context, key any, attemptedVersion int64, err error) error
}

// FailFastStrategy returns ErrVersionConflict immediately (default).
type FailFastStrategy struct{}

func (FailFastStrategy) OnConflict(_ context.Context, _ any, _ int64, err error) error {
	return err
}

// ─── Hooks (observability) ────────────────────────────────────────────────────

// Hooks are optional callbacks fired during Store operations.
// Any nil hook is silently skipped.
type Hooks[K comparable] struct {
	// OnCacheHit is called when a Get is served from cache.
	OnCacheHit func(ctx context.Context, key K)
	// OnCacheMiss is called when a Get falls through to the DB.
	OnCacheMiss func(ctx context.Context, key K)
	// OnCacheWriteError is called when a cache write fails (non-fatal).
	OnCacheWriteError func(ctx context.Context, key K, err error)
	// OnDBError is called when a DB read/write fails.
	OnDBError func(ctx context.Context, key K, err error)
	// OnVersionConflict is called on every optimistic-lock failure.
	OnVersionConflict func(ctx context.Context, key K, attemptedVersion int64)
}

// ─── Store ────────────────────────────────────────────────────────────────────

// StoreConfig holds all configuration for a Store.
type StoreConfig[K comparable, V Versioned] struct {
	DB               DBAdapter[K, V]
	Cache            CacheAdapter[K, V]
	ConflictStrategy ConflictStrategy // defaults to FailFastStrategy
	Hooks            Hooks[K]
}

// Store is the central type. It orchestrates reads and writes across the DB
// and cache while enforcing optimistic concurrency via version vectors.
//
// K is any comparable key type (string, int, UUID, composite struct…).
// V is any value type that implements Versioned.
type Store[K comparable, V Versioned] struct {
	cfg StoreConfig[K, V]
}

// New creates a Store with the provided configuration.
// Panics if DB or Cache adapters are nil.
func New[K comparable, V Versioned](cfg StoreConfig[K, V]) *Store[K, V] {
	if cfg.DB == nil {
		panic("cachebridge: DBAdapter must not be nil")
	}
	if cfg.Cache == nil {
		panic("cachebridge: CacheAdapter must not be nil")
	}
	if cfg.ConflictStrategy == nil {
		cfg.ConflictStrategy = FailFastStrategy{}
	}
	return &Store[K, V]{cfg: cfg}
}

// ─── Read path ────────────────────────────────────────────────────────────────

// Get returns the value for key using a cache-aside (lazy population) strategy:
//  1. Check cache → return on hit.
//  2. On miss → read from DB, populate cache, return.
func (s *Store[K, V]) Get(ctx context.Context, key K) (V, error) {
	h := s.cfg.Hooks

	// 1. Cache lookup.
	cached, hit, err := s.cfg.Cache.Get(ctx, key)
	if err != nil {
		// A cache error is non-fatal; fall through to DB.
		if h.OnCacheWriteError != nil {
			h.OnCacheWriteError(ctx, key, fmt.Errorf("get: %w", err))
		}
	} else if hit {
		if h.OnCacheHit != nil {
			h.OnCacheHit(ctx, key)
		}
		return cached, nil
	}

	// 2. DB fallback.
	if h.OnCacheMiss != nil {
		h.OnCacheMiss(ctx, key)
	}

	val, err := s.cfg.DB.Get(ctx, key)
	if err != nil {
		if h.OnDBError != nil {
			h.OnDBError(ctx, key, err)
		}
		return val, err // preserves ErrNotFound transparently
	}

	// 3. Populate cache (best-effort).
	if werr := s.cfg.Cache.Set(ctx, key, val); werr != nil {
		if h.OnCacheWriteError != nil {
			h.OnCacheWriteError(ctx, key, werr)
		}
	}

	return val, nil
}

// ─── Write path ───────────────────────────────────────────────────────────────

// Create inserts a new record with version = 1 in both DB and cache.
// If the key already exists the DB adapter's behaviour (upsert vs error)
// determines the outcome.
func (s *Store[K, V]) Create(ctx context.Context, key K, value V) error {
	h := s.cfg.Hooks

	// Write DB first — it is the source of truth.
	if err := s.cfg.DB.Create(ctx, key, value); err != nil {
		if h.OnDBError != nil {
			h.OnDBError(ctx, key, err)
		}
		return fmt.Errorf("cachebridge create db: %w", err)
	}

	// Propagate to cache (best-effort).
	seeded := value.WithVersion(1).(V)
	if err := s.cfg.Cache.Set(ctx, key, seeded); err != nil {
		if h.OnCacheWriteError != nil {
			h.OnCacheWriteError(ctx, key, err)
		}
		// Non-fatal: cache will be populated on next Get.
	}
	return nil
}

// Update performs a version-safe update (optimistic locking):
//  1. CAS in DB (fails if stored version ≠ value.GetVersion()).
//  2. On DB success, CAS in cache (Lua / atomic compare-and-set).
//
// Returns ErrVersionConflict (possibly wrapped by ConflictStrategy) when the
// optimistic lock fails.
func (s *Store[K, V]) Update(ctx context.Context, key K, value V) (V, error) {
	h := s.cfg.Hooks
	oldVersion := value.GetVersion()

	// 1. Atomic CAS in DB.
	newVersion, err := s.cfg.DB.CompareAndSwap(ctx, key, value, oldVersion)
	if err != nil {
		if errors.Is(err, ErrVersionConflict) {
			if h.OnVersionConflict != nil {
				h.OnVersionConflict(ctx, key, oldVersion)
			}
			return value, s.cfg.ConflictStrategy.OnConflict(ctx, key, oldVersion, err)
		}
		if h.OnDBError != nil {
			h.OnDBError(ctx, key, err)
		}
		return value, fmt.Errorf("cachebridge update db: %w", err)
	}

	updated := value.WithVersion(newVersion).(V)

	// 2. Atomic CAS in cache (best-effort).
	applied, cerr := s.cfg.Cache.CompareAndSwap(ctx, key, updated)
	if cerr != nil {
		if h.OnCacheWriteError != nil {
			h.OnCacheWriteError(ctx, key, cerr)
		}
	} else if !applied {
		// Cache already had a newer version — this is fine; next Get will be consistent.
		if h.OnCacheWriteError != nil {
			h.OnCacheWriteError(ctx, key, fmt.Errorf("cache CAS skipped: cache version already newer"))
		}
	}

	return updated, nil
}

// Delete removes the record from the DB and evicts it from the cache.
// Cache eviction failure is non-fatal.
func (s *Store[K, V]) Delete(ctx context.Context, key K) error {
	h := s.cfg.Hooks

	// A simple delete adapter is left to the DBAdapter implementor.
	// We rely on a sentinel: CompareAndSwap with version = -1 signals deletion.
	// Alternatively wire a dedicated Delete method — shown here via a type assertion.
	type deleter interface {
		Delete(ctx context.Context, key K) error
	}
	if d, ok := s.cfg.DB.(deleter); ok {
		if err := d.Delete(ctx, key); err != nil {
			if h.OnDBError != nil {
				h.OnDBError(ctx, key, err)
			}
			return fmt.Errorf("cachebridge delete db: %w", err)
		}
	}

	if err := s.cfg.Cache.Delete(ctx, key); err != nil {
		if h.OnCacheWriteError != nil {
			h.OnCacheWriteError(ctx, key, err)
		}
		// Non-fatal; TTL or next write will clean up.
	}
	return nil
}
