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
	for _, name := range []string{"NEXUS_WORKER_CONCURRENCY", "NEXUS_MAX_REQUEST_BYTES", "NEXUS_TERMINAL_RETENTION_DAYS", "NEXUS_MAX_QUEUED_JOBS", "NEXUS_DB_MAX_OPEN_CONNS", "NEXUS_DB_MAX_IDLE_CONNS", "NEXUS_WORKER_POLL_INTERVAL", "NEXUS_JOB_TIMEOUT", "NEXUS_LEASE_DURATION", "NEXUS_HEARTBEAT_INTERVAL", "NEXUS_WORKER_DRAIN_TIMEOUT"} {
		t.Setenv(name, "")
	}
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

func TestLoadRuntimeConfigRejectsInvalidResourceSettings(t *testing.T) {
	setRuntimeTestDefaults(t)
	t.Setenv("NEXUS_WORKER_CONCURRENCY", "0")
	if _, err := loadRuntimeConfig(); err == nil {
		t.Fatal("expected invalid concurrency to be rejected")
	}
	setRuntimeTestDefaults(t)
	t.Setenv("NEXUS_HEARTBEAT_INTERVAL", "30s")
	if _, err := loadRuntimeConfig(); err == nil {
		t.Fatal("expected heartbeat >= lease to be rejected")
	}
	setRuntimeTestDefaults(t)
	t.Setenv("NEXUS_DB_MAX_IDLE_CONNS", "21")
	if _, err := loadRuntimeConfig(); err == nil {
		t.Fatal("expected idle connections above open limit to be rejected")
	}
}

func TestLoadRuntimeConfigLoadsResourceSettings(t *testing.T) {
	setRuntimeTestDefaults(t)
	t.Setenv("NEXUS_WORKER_CONCURRENCY", "8")
	t.Setenv("NEXUS_MAX_QUEUED_JOBS", "500")
	t.Setenv("NEXUS_TERMINAL_RETENTION_DAYS", "30")
	t.Setenv("NEXUS_DB_MAX_OPEN_CONNS", "40")
	t.Setenv("NEXUS_DB_MAX_IDLE_CONNS", "10")
	cfg, err := loadRuntimeConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.workerConcurrency != 8 || cfg.maxQueuedJobs != 500 || cfg.retentionDays != 30 || cfg.dbMaxOpen != 40 || cfg.dbMaxIdle != 10 {
		t.Fatalf("resource configuration not loaded: %+v", cfg)
	}
}
