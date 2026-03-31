// Package main shows how to wire cachebridge with the MySQL and Redis adapters
// for a simple Todo entity.
//
// Run with:
//
//	MYSQL_DSN="user:pass@tcp(localhost:3306)/todos" \
//	REDIS_ADDR="localhost:6379" \
//	go run ./examples/todoapp
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"

	"github.com/SouravKabiraj/gocachebridge/adapters/mysqldb"
	"github.com/SouravKabiraj/gocachebridge/adapters/rediscache"
	"github.com/SouravKabiraj/gocachebridge/cachebridge"
	"github.com/go-redis/redis/v8"
	_ "github.com/go-sql-driver/mysql"
)

// ─── Entity ───────────────────────────────────────────────────────────────────

// Todo is our domain entity. It must implement cachebridge.Versioned.
type Todo struct {
	ID      string `json:"id"`
	Title   string `json:"title"`
	Done    bool   `json:"done"`
	Version int64  `json:"version"`
}

func (t Todo) GetVersion() int64                         { return t.Version }
func (t Todo) WithVersion(v int64) cachebridge.Versioned { t.Version = v; return t }

// ─── MySQL RowMapper ──────────────────────────────────────────────────────────

type todoMapper struct{}

func (todoMapper) SelectCols() string { return "`title`, `done`, `version`" }
func (todoMapper) UpdateCols() string { return "`title`=?, `done`=?" }
func (todoMapper) Args(t Todo) []any  { return []any{t.Title, t.Done} }

func (todoMapper) ScanRow(row *sql.Row) (Todo, error) {
	var t Todo
	var done int // MySQL stores TINYINT for booleans
	if err := row.Scan(&t.Title, &done, &t.Version); err != nil {
		return t, err
	}
	t.Done = done == 1
	return t, nil
}

// ─── Wire-up ──────────────────────────────────────────────────────────────────

func main() {
	ctx := context.Background()

	// — MySQL —
	dsn := os.Getenv("MYSQL_DSN")
	if dsn == "" {
		dsn = "root:@tcp(localhost:3306)/todos?parseTime=true"
	}
	sqlDB, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Fatalf("open mysql: %v", err)
	}
	defer sqlDB.Close()

	dbAdapter := mysqldb.New(mysqldb.Config[string, Todo]{
		DB:        sqlDB,
		Table:     "todos",
		Mapper:    todoMapper{},
		KeyColumn: "id",
	})

	// — Redis —
	redisAddr := os.Getenv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()

	cacheAdapter := rediscache.New(rdb, rediscache.JSONFieldMapper[string, Todo]{Prefix: "todo"})

	// — Store —
	store := cachebridge.New(cachebridge.StoreConfig[string, Todo]{
		DB:    dbAdapter,
		Cache: cacheAdapter,
		Hooks: cachebridge.Hooks[string]{
			OnCacheHit:  func(_ context.Context, k string) { log.Printf("cache hit: %s", k) },
			OnCacheMiss: func(_ context.Context, k string) { log.Printf("cache miss: %s", k) },
			OnDBError:   func(_ context.Context, k string, e error) { log.Printf("db error [%s]: %v", k, e) },
		},
	})

	// — Demo operations —
	todo := Todo{ID: "todo-1", Title: "Bootstrap cachebridge", Done: false}

	if err := store.Create(ctx, todo.ID, todo); err != nil {
		log.Fatalf("create: %v", err)
	}
	fmt.Println("Created:", todo.ID)

	got, err := store.Get(ctx, todo.ID)
	if err != nil {
		log.Fatalf("get: %v", err)
	}
	fmt.Printf("Got: %+v\n", got)

	updated, err := store.Update(ctx, todo.ID, Todo{ID: todo.ID, Title: "Bootstrap cachebridge ✓", Done: true, Version: got.Version})
	if err != nil {
		log.Fatalf("update: %v", err)
	}
	fmt.Printf("Updated: %+v\n", updated)

	if err := store.Delete(ctx, todo.ID); err != nil {
		log.Fatalf("delete: %v", err)
	}
	fmt.Println("Deleted:", todo.ID)
}
