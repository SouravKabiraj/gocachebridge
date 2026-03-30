# cachebridge

A generic, race-safe write-through cache layer for Go that keeps a subset of a primary database in a fast cache (Redis/Dragonfly/Memcached).

## Features

- **Zero coupling** — adapters for any DB or cache technology via interfaces
- **Generics-first** — one `Store[K, V]` works for every entity
- **Optimistic locking** — version vectors on every record prevent lost updates
- **Pluggable conflict strategy** — retry, fail-fast, or custom
- **Observable** — hook callbacks for metrics, tracing, and logging
- **Cache-aside reads** — lazy population; cache errors are non-fatal

## Architecture

```
┌──────────────┐      ┌─────────────────────┐      ┌──────────────────────┐
│   Your App   │─────▶│  cachebridge.Store   │─────▶│  DBAdapter (MySQL…)  │
└──────────────┘      │                     │      └──────────────────────┘
                      │  Get / Create /     │
                      │  Update / Delete    │─────▶│ CacheAdapter (Redis…)│
                      └─────────────────────┘      └──────────────────────┘
```

### Read path (cache-aside)
1. Check cache → return on hit
2. On miss → read DB, populate cache, return

### Write path (optimistic locking)
1. `CompareAndSwap` in DB (fails if stored version ≠ provided version)
2. On DB success, `CompareAndSwap` in cache (Lua script; best-effort)

## Installation

```bash
go get github.com/yourusername/cachebridge
```

## Quick start

```go
package main

import (
    "context"
    "github.com/yourusername/cachebridge/cachebridge"
    "github.com/yourusername/cachebridge/adapters/mysqldb"
    "github.com/yourusername/cachebridge/adapters/rediscache"
)

// 1. Define your entity — must implement cachebridge.Versioned
type Todo struct {
    ID      string
    Title   string
    Version int64
}

func (t Todo) GetVersion() int64                      { return t.Version }
func (t Todo) WithVersion(v int64) cachebridge.Versioned { t.Version = v; return t }

func main() {
    ctx := context.Background()

    // 2. Wire adapters
    dbAdapter    := mysqldb.New(mysqldb.Config[string, Todo]{ /* ... */ })
    cacheAdapter := rediscache.New(rdb, rediscache.JSONFieldMapper[string, Todo]{Prefix: "todo"})

    // 3. Create store
    store := cachebridge.New(cachebridge.StoreConfig[string, Todo]{
        DB:    dbAdapter,
        Cache: cacheAdapter,
        Hooks: cachebridge.Hooks[string]{
            OnCacheHit:  func(_ context.Context, k string) { /* metrics */ },
            OnCacheMiss: func(_ context.Context, k string) { /* metrics */ },
        },
    })

    // 4. Use it
    store.Create(ctx, "t1", Todo{ID: "t1", Title: "Ship it"})
    todo, _  := store.Get(ctx, "t1")
    updated, _ := store.Update(ctx, "t1", Todo{ID: "t1", Title: "Done!", Version: todo.Version})
    store.Delete(ctx, "t1")
    _ = updated
}
```

## Module structure

```
cachebridge/
├── cachebridge/          # Core: Store, interfaces, errors, hooks
│   ├── store.go
│   └── store_test.go
├── adapters/
│   ├── mysqldb/          # MySQL DBAdapter (database/sql)
│   │   └── mysql.go
│   └── rediscache/       # Redis/Dragonfly CacheAdapter (go-redis)
│       └── redis.go
├── examples/
│   └── todoapp/          # End-to-end wiring example
│       └── main.go
├── go.mod
└── README.md
```

## Implementing your own adapter

### DBAdapter

```go
type MyDBAdapter struct{ /* ... */ }

func (a *MyDBAdapter) Get(ctx context.Context, key string) (MyEntity, error)                              { /* ... */ }
func (a *MyDBAdapter) Create(ctx context.Context, key string, value MyEntity) error                       { /* ... */ }
func (a *MyDBAdapter) CompareAndSwap(ctx context.Context, key string, value MyEntity, oldVer int64) (int64, error) { /* ... */ }
// Optional: Delete(ctx context.Context, key string) error
```

### CacheAdapter

```go
type MyCacheAdapter struct{ /* ... */ }

func (a *MyCacheAdapter) Get(ctx context.Context, key string) (MyEntity, bool, error)            { /* ... */ }
func (a *MyCacheAdapter) Set(ctx context.Context, key string, value MyEntity) error              { /* ... */ }
func (a *MyCacheAdapter) CompareAndSwap(ctx context.Context, key string, value MyEntity) (bool, error) { /* ... */ }
func (a *MyCacheAdapter) Delete(ctx context.Context, key string) error                           { /* ... */ }
```

## Conflict strategies

The default is `FailFastStrategy` which returns `ErrVersionConflict` immediately. Implement `ConflictStrategy` for custom retry logic:

```go
type RetryStrategy struct{ MaxRetries int }

func (r RetryStrategy) OnConflict(ctx context.Context, key any, ver int64, err error) error {
    // re-read from DB, apply mutations, retry update...
    return err
}
```

## Running tests

```bash
go test ./cachebridge/...
```

## MySQL schema

```sql
CREATE TABLE todos (
    `id`      VARCHAR(255) PRIMARY KEY,
    `title`   TEXT         NOT NULL,
    `done`    TINYINT(1)   NOT NULL DEFAULT 0,
    `version` BIGINT       NOT NULL DEFAULT 1
);
```

## License

MIT
