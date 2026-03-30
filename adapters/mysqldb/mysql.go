// Package mysqldb provides a MySQL-backed DBAdapter for cachebridge.
//
// It expects a table with at minimum:
//
//	CREATE TABLE <name> (
//	    `key`     VARCHAR(255) PRIMARY KEY,
//	    `value`   TEXT,       -- or JSON, BLOB, etc.
//	    `version` BIGINT DEFAULT 1
//	);
//
// For custom entity shapes, implement the RowMapper interface.
package mysqldb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/SouravKabiraj/gocachebridge/cachebridge"
)

// RowMapper converts between a SQL row and an application value V.
// Implement this for every entity stored in a given table.
type RowMapper[K comparable, V cachebridge.Versioned] interface {
	// ScanRow scans the columns returned by SelectCols into a value V.
	ScanRow(row *sql.Row) (V, error)

	// Args returns the SQL arguments for an INSERT / UPDATE of value V,
	// excluding key and version (which are handled by the adapter).
	Args(value V) []any

	// SelectCols returns the column list for SELECT (must include version as last).
	// Example: "`value`, `version`"
	SelectCols() string

	// UpdateCols returns the SET clause for UPDATE (must NOT include version or key).
	// Example: "`value`=?"
	UpdateCols() string
}

// Adapter is the MySQL implementation of cachebridge.DBAdapter.
type Adapter[K comparable, V cachebridge.Versioned] struct {
	db        *sql.DB
	table     string
	mapper    RowMapper[K, V]
	keyColumn string // default: "key"
}

// Config holds construction parameters.
type Config[K comparable, V cachebridge.Versioned] struct {
	DB        *sql.DB
	Table     string
	Mapper    RowMapper[K, V]
	KeyColumn string // optional, defaults to "key"
}

// New creates a new MySQL Adapter.
func New[K comparable, V cachebridge.Versioned](cfg Config[K, V]) *Adapter[K, V] {
	kc := cfg.KeyColumn
	if kc == "" {
		kc = "key"
	}
	return &Adapter[K, V]{
		db:        cfg.DB,
		table:     cfg.Table,
		mapper:    cfg.Mapper,
		keyColumn: kc,
	}
}

// Get implements cachebridge.DBAdapter.
func (a *Adapter[K, V]) Get(ctx context.Context, key K) (V, error) {
	q := fmt.Sprintf(
		"SELECT %s FROM `%s` WHERE `%s`=?",
		a.mapper.SelectCols(), a.table, a.keyColumn,
	)
	row := a.db.QueryRowContext(ctx, q, key)
	val, err := a.mapper.ScanRow(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return val, cachebridge.ErrNotFound
		}
		return val, fmt.Errorf("mysqldb get: %w", err)
	}
	return val, nil
}

// Create implements cachebridge.DBAdapter.
// Uses INSERT … ON DUPLICATE KEY UPDATE so it behaves as an upsert (version resets to 1).
func (a *Adapter[K, V]) Create(ctx context.Context, key K, value V) error {
	args := a.mapper.Args(value)

	// Build placeholder list for VALUES clause (key + user args + version).
	placeholders := "?"
	for range args {
		placeholders += ",?"
	}
	placeholders += ",1"

	// Build the ON DUPLICATE SET clause (user cols only; version resets to 1).
	q := fmt.Sprintf(
		"INSERT INTO `%s` (`%s`,%s,`version`) VALUES (%s) ON DUPLICATE KEY UPDATE %s, `version`=1",
		a.table,
		a.keyColumn,
		colNames(a.mapper.UpdateCols()),
		placeholders,
		a.mapper.UpdateCols(),
	)

	fullArgs := append([]any{key}, args...)
	fullArgs = append(fullArgs, args...) // duplicated for the ON DUPLICATE SET clause
	_, err := a.db.ExecContext(ctx, q, fullArgs...)
	if err != nil {
		return fmt.Errorf("mysqldb create: %w", err)
	}
	return nil
}

// CompareAndSwap implements cachebridge.DBAdapter.
func (a *Adapter[K, V]) CompareAndSwap(ctx context.Context, key K, value V, oldVersion int64) (int64, error) {
	q := fmt.Sprintf(
		"UPDATE `%s` SET %s, `version`=`version`+1 WHERE `%s`=? AND `version`=?",
		a.table, a.mapper.UpdateCols(), a.keyColumn,
	)

	args := a.mapper.Args(value)
	args = append(args, key, oldVersion)

	res, err := a.db.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, fmt.Errorf("mysqldb cas: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("mysqldb cas rows: %w", err)
	}
	if n == 0 {
		return 0, cachebridge.ErrVersionConflict
	}
	return oldVersion + 1, nil
}

// Delete is an optional extension beyond DBAdapter.
func (a *Adapter[K, V]) Delete(ctx context.Context, key K) error {
	q := fmt.Sprintf("DELETE FROM `%s` WHERE `%s`=?", a.table, a.keyColumn)
	_, err := a.db.ExecContext(ctx, q, key)
	if err != nil {
		return fmt.Errorf("mysqldb delete: %w", err)
	}
	return nil
}

// colNames strips the "=?" part from an UpdateCols() string to extract column names.
// e.g. "`value`=?,`priority`=?" → "`value`,`priority`"
func colNames(setCols string) string {
	result := ""
	segments := splitComma(setCols)
	for i, s := range segments {
		idx := indexByte(s, '=')
		if idx >= 0 {
			s = s[:idx]
		}
		if i > 0 {
			result += ","
		}
		result += s
	}
	return result
}

func splitComma(s string) []string {
	var parts []string
	cur := ""
	for _, c := range s {
		if c == ',' {
			parts = append(parts, cur)
			cur = ""
		} else {
			cur += string(c)
		}
	}
	parts = append(parts, cur)
	return parts
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
