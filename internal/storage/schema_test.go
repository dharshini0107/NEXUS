package storage

import (
	"context"
	"path/filepath"
	"testing"
)

func TestLeaseSchemaColumnsExist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "schema.db")

	store, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	rows, err := store.db.QueryContext(
		context.Background(),
		`PRAGMA table_info(jobs)`,
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	found := map[string]bool{}

	for rows.Next() {
		var cid, notNull, pk int
		var name, columnType string
		var defaultValue interface{}

		if err := rows.Scan(
			&cid, &name, &columnType,
			&notNull, &defaultValue, &pk,
		); err != nil {
			t.Fatal(err)
		}

		found[name] = true
	}

	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}

	for _, column := range []string{
		"lease_until",
		"fencing_token",
	} {
		if !found[column] {
			t.Errorf("missing database column: %s", column)
		}
	}
}
