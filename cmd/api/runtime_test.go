package main

import (
	"testing"
)

const testAPIToken = "0123456789abcdef0123456789abcdef"

func setRuntimeTestDefaults(t *testing.T) {
	t.Helper()
	t.Setenv("NEXUS_ROLE", "")
	t.Setenv("NEXUS_DATABASE_URL", "")
	t.Setenv("NEXUS_API_TOKEN", testAPIToken)
	t.Setenv("NEXUS_ADDR", "")
	t.Setenv("NEXUS_METRICS_ADDR", "")
}

func TestLoadRuntimeConfigDefaultsToAll(t *testing.T) {
	setRuntimeTestDefaults(t)

	cfg, err := loadRuntimeConfig()
	if err != nil {
		t.Fatalf("loadRuntimeConfig() error = %v", err)
	}

	if cfg.role != "all" {
		t.Errorf("role = %q, want all", cfg.role)
	}
	if cfg.apiAddress != ":8080" {
		t.Errorf("apiAddress = %q, want :8080", cfg.apiAddress)
	}
	if cfg.metricsAddr != ":9091" {
		t.Errorf("metricsAddr = %q, want :9091", cfg.metricsAddr)
	}
	if cfg.apiToken != testAPIToken {
		t.Error("API token was not loaded correctly")
	}
}

func TestLoadRuntimeConfigRejectsUnknownRole(t *testing.T) {
	setRuntimeTestDefaults(t)
	t.Setenv("NEXUS_ROLE", "scheduler")

	_, err := loadRuntimeConfig()
	if err == nil {
		t.Fatal("expected error for unknown runtime role")
	}
}

func TestLoadRuntimeConfigRequiresPostgresForSplitRoles(t *testing.T) {
	for _, role := range []string{"api", "worker"} {
		t.Run(role, func(t *testing.T) {
			setRuntimeTestDefaults(t)
			t.Setenv("NEXUS_ROLE", role)

			_, err := loadRuntimeConfig()
			if err == nil {
				t.Fatalf("expected error when %s role has no database URL", role)
			}
		})
	}
}

func TestLoadRuntimeConfigAcceptsSplitRoleConfiguration(t *testing.T) {
	for _, role := range []string{"api", "worker"} {
		t.Run(role, func(t *testing.T) {
			setRuntimeTestDefaults(t)
			t.Setenv("NEXUS_ROLE", role)
			t.Setenv(
				"NEXUS_DATABASE_URL",
				"postgres://nexus_user:password@localhost:5432/nexus?sslmode=disable",
			)

			cfg, err := loadRuntimeConfig()
			if err != nil {
				t.Fatalf("loadRuntimeConfig() error = %v", err)
			}

			if cfg.role != role {
				t.Errorf("role = %q, want %q", cfg.role, role)
			}
			if cfg.databaseURL == "" {
				t.Error("databaseURL is empty")
			}
		})
	}
}
