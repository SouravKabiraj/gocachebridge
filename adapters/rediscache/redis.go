// Package rediscache provides a Redis / Dragonfly-backed CacheAdapter for cachebridge.
//
// Each cached entity is stored as a Redis Hash (HSET/HGETALL) so all fields
// land in a single key, and the version-guarded update is expressed as a
// single Lua script that executes atomically on the server.
package rediscache

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/SouravKabiraj/gocachebridge/cachebridge"

	"github.com/go-redis/redis/v8"
)

// FieldMapper converts between a Versioned value and a flat map of Redis Hash
// fields. Implement one per entity type.
//
// Convention: the "version" field is always managed by the adapter itself and
// must NOT appear in the map returned by ToFields / consumed by FromFields.
type FieldMapper[K comparable, V cachebridge.Versioned] interface {
	// HashKey returns the Redis key for a given entity key.
	// Example: func(k string) string { return "todo:" + k }
	HashKey(key K) string

	// ToFields serialises the value (minus version) into a string map.
	ToFields(value V) map[string]string

	// FromFields deserialises a string map + version back into V.
	FromFields(fields map[string]string, version int64) (V, error)
}

// JSONFieldMapper is a generic FieldMapper that serialises V to a single
// "data" JSON field. Use it when you don't need per-field Redis queries.
type JSONFieldMapper[K comparable, V cachebridge.Versioned] struct {
	Prefix string // e.g. "todo"
}

func (m JSONFieldMapper[K, V]) HashKey(key K) string {
	return fmt.Sprintf("%s:%v", m.Prefix, key)
}

func (m JSONFieldMapper[K, V]) ToFields(value V) map[string]string {
	b, _ := json.Marshal(value)
	return map[string]string{"data": string(b)}
}

func (m JSONFieldMapper[K, V]) FromFields(fields map[string]string, version int64) (V, error) {
	var zero V
	raw, ok := fields["data"]
	if !ok {
		return zero, fmt.Errorf("rediscache: missing 'data' field")
	}
	var v V
	if err := json.Unmarshal([]byte(raw), &v); err != nil {
		return zero, fmt.Errorf("rediscache unmarshal: %w", err)
	}
	return v.WithVersion(version).(V), nil
}

// Adapter is the Redis/Dragonfly implementation of cachebridge.CacheAdapter.
type Adapter[K comparable, V cachebridge.Versioned] struct {
	rdb    *redis.Client
	mapper FieldMapper[K, V]
}

// New creates a new Redis Adapter.
func New[K comparable, V cachebridge.Versioned](rdb *redis.Client, mapper FieldMapper[K, V]) *Adapter[K, V] {
	return &Adapter[K, V]{rdb: rdb, mapper: mapper}
}

// Get implements cachebridge.CacheAdapter.
// Uses a single HGETALL — one round-trip for all fields including version.
func (a *Adapter[K, V]) Get(ctx context.Context, key K) (V, bool, error) {
	var zero V
	hk := a.mapper.HashKey(key)

	fields, err := a.rdb.HGetAll(ctx, hk).Result()
	if err != nil {
		return zero, false, fmt.Errorf("rediscache get: %w", err)
	}
	if len(fields) == 0 {
		return zero, false, nil // miss
	}

	version, err := strconv.ParseInt(fields["version"], 10, 64)
	if err != nil {
		// Corrupted entry — treat as miss so DB re-populates.
		return zero, false, nil
	}
	delete(fields, "version")

	val, err := a.mapper.FromFields(fields, version)
	if err != nil {
		return zero, false, nil // treat corrupt entry as miss
	}
	return val, true, nil
}

// Set implements cachebridge.CacheAdapter.
// Writes all fields + version in a single HSET call.
func (a *Adapter[K, V]) Set(ctx context.Context, key K, value V) error {
	hk := a.mapper.HashKey(key)
	kv := a.buildKV(value)
	if err := a.rdb.HSet(ctx, hk, kv...).Err(); err != nil {
		return fmt.Errorf("rediscache set: %w", err)
	}
	return nil
}

// CompareAndSwap implements cachebridge.CacheAdapter.
// The Lua script atomically checks the stored version and only overwrites if
// the incoming version is strictly greater (preventing stale writers from
// clobbering a newer cache entry).
//
//	KEYS[1]  = hash key
//	ARGV[1]  = new version (string)
//	ARGV[2…] = alternating field/value pairs
//
// Returns (true, nil) when applied, (false, nil) when skipped.
func (a *Adapter[K, V]) CompareAndSwap(ctx context.Context, key K, value V) (bool, error) {
	hk := a.mapper.HashKey(key)
	newVersion := value.GetVersion()

	fields := a.mapper.ToFields(value)
	argPairs := make([]any, 0, len(fields)*2)
	for k, v := range fields {
		argPairs = append(argPairs, k, v)
	}

	luaScript := `
local current = tonumber(redis.call('HGET', KEYS[1], 'version'))
local new_ver  = tonumber(ARGV[1])
if current ~= nil and current >= new_ver then
    return 0
end
local args = {'HSET', KEYS[1], 'version', ARGV[1]}
for i = 2, #ARGV do
    table.insert(args, ARGV[i])
end
redis.call(unpack(args))
return 1
`
	argv := append([]any{strconv.FormatInt(newVersion, 10)}, argPairs...)
	result, err := a.rdb.Eval(ctx, luaScript, []string{hk}, argv...).Int()
	if err != nil {
		return false, fmt.Errorf("rediscache cas lua: %w", err)
	}
	return result == 1, nil
}

// Delete implements cachebridge.CacheAdapter.
func (a *Adapter[K, V]) Delete(ctx context.Context, key K) error {
	if err := a.rdb.Del(ctx, a.mapper.HashKey(key)).Err(); err != nil {
		return fmt.Errorf("rediscache delete: %w", err)
	}
	return nil
}

// buildKV flattens an entity into the []any expected by redis.HSet.
// Layout: ["version", v, "field1", val1, "field2", val2, …]
func (a *Adapter[K, V]) buildKV(value V) []any {
	fields := a.mapper.ToFields(value)
	kv := make([]any, 0, (len(fields)+1)*2)
	kv = append(kv, "version", strconv.FormatInt(value.GetVersion(), 10))
	for k, v := range fields {
		kv = append(kv, k, v)
	}
	return kv
}
