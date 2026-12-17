package main

import (
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/dharshini0107/nexus/internal/storage"
)

func TestHealthDoesNotDependOnStorage(t *testing.T) {
	server := &Server{}

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	server.health(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected liveness 200, got %d", rec.Code)
	}
}

func TestReadinessReturnsOKWhenStorageAvailable(t *testing.T) {
	server := newTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	server.ready(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected readiness 200, got %d: %s",
			rec.Code, rec.Body.String())
	}
}

func TestReadinessReturnsUnavailableWhenStorageFails(t *testing.T) {
	store, err := storage.OpenSQLite(
		filepath.Join(t.TempDir(), "readiness-outage.db"),
	)
	if err != nil {
		t.Fatal(err)
	}

	server := &Server{store: store}

	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec := httptest.NewRecorder()

	server.ready(rec, req)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected readiness 503, got %d: %s",
			rec.Code, rec.Body.String())
	}
}
