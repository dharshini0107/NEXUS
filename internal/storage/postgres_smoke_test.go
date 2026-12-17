package storage

import (
	"context"
	"os"
	"testing"
)

func TestPostgresSmoke(t *testing.T) {
	dsn := os.Getenv("NEXUS_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("NEXUS_TEST_DATABASE_URL not configured")
	}

	store, err := OpenPostgres(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	stats, err := store.QueueStats(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("PostgreSQL connected; queue stats: %+v", stats)
}
