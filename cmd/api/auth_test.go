package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLoadAPIToken(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		wantErr bool
	}{
		{"missing", "", true},
		{"too short", "short-token", true},
		{"valid", "0123456789abcdef0123456789abcdef", false},
		{"leading whitespace", " 0123456789abcdef0123456789abcdef", true},
		{"trailing whitespace", "0123456789abcdef0123456789abcdef ", true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("NEXUS_API_TOKEN", tt.value)

			_, err := loadAPIToken()
			if (err != nil) != tt.wantErr {
				t.Fatalf("loadAPIToken() error = %v, wantErr %v",
					err, tt.wantErr)
			}
		})
	}
}

func TestBearerAuth(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"

	handlerCalled := false

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handlerCalled = true
		w.WriteHeader(http.StatusOK)
	})

	handler := bearerAuth(token, next)

	tests := []struct {
		name       string
		header     string
		wantStatus int
	}{
		{"missing", "", http.StatusUnauthorized},
		{"wrong scheme", "Basic " + token, http.StatusUnauthorized},
		{"wrong token", "Bearer incorrect", http.StatusUnauthorized},
		{"valid token", "Bearer " + token, http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handlerCalled = false

			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tt.header != "" {
				req.Header.Set("Authorization", tt.header)
			}

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			if rec.Code != tt.wantStatus {
				t.Fatalf("got status %d, want %d",
					rec.Code, tt.wantStatus)
			}

			if handlerCalled != (tt.wantStatus == http.StatusOK) {
				t.Fatalf("handlerCalled = %v", handlerCalled)
			}
		})
	}
}

func TestConfiguredAddress(t *testing.T) {
	t.Setenv("NEXUS_ADDR", "")
	if got := configuredAddress(); got != ":8080" {
		t.Fatalf("default address = %q", got)
	}

	t.Setenv("NEXUS_ADDR", "127.0.0.1:9090")
	if got := configuredAddress(); got != "127.0.0.1:9090" {
		t.Fatalf("configured address = %q", got)
	}
}
