package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/dharshini0107/nexus/internal/storage"
	"github.com/dharshini0107/nexus/internal/worker"
)

const (
	defaultWorkerConcurrency = 3
	defaultMetricsAddress    = ":9091"
)

type runtimeConfig struct {
	role               string
	databaseURL        string
	apiAddress         string
	metricsAddr        string
	apiToken           string
	workerConcurrency  int
	maxRequestBytes    int64
	retentionDays      int
	maxQueuedJobs      int64
	workerDrainTimeout time.Duration
	dbMaxOpen          int
	dbMaxIdle          int
	workerPollInterval time.Duration
	jobTimeout         time.Duration
	leaseDuration      time.Duration
	heartbeatInterval  time.Duration
}

func envInt(name string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func configuredMaxRequestBytes() int64 { return int64(envInt("NEXUS_MAX_REQUEST_BYTES", 64*1024)) }

func startRetentionMaintenance(store storage.JobStore, days int) func() {
	if days <= 0 {
		return func() {}
	}
	lifecycle, ok := store.(storage.LifecycleStore)
	if !ok {
		slog.Error("retention configured but storage does not support lifecycle cleanup")
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Hour)
		defer ticker.Stop()
		for {
			cleanup := func() {
				cutoff := time.Now().UTC().Add(-time.Duration(days) * 24 * time.Hour)
				for {
					callCtx, stop := context.WithTimeout(ctx, 10*time.Second)
					n, err := lifecycle.PurgeTerminalBefore(callCtx, cutoff, 1000)
					stop()
					if err != nil {
						slog.Error("terminal job retention cleanup failed", "error", err)
						return
					}
					if n < 1000 {
						return
					}
				}
			}
			cleanup()
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return func() { cancel(); <-done }
}

func validateIntegerEnvironment(names ...string) error {
	for _, name := range names {
		if value := strings.TrimSpace(os.Getenv(name)); value != "" {
			if _, err := strconv.Atoi(value); err != nil {
				return fmt.Errorf("%s must be an integer: %w", name, err)
			}
		}
	}
	return nil
}

func strictDuration(name string, fallback time.Duration) (time.Duration, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

func loadRuntimeConfig() (runtimeConfig, error) {
	if err := validateIntegerEnvironment("NEXUS_WORKER_CONCURRENCY", "NEXUS_MAX_REQUEST_BYTES", "NEXUS_TERMINAL_RETENTION_DAYS", "NEXUS_MAX_QUEUED_JOBS", "NEXUS_DB_MAX_OPEN_CONNS", "NEXUS_DB_MAX_IDLE_CONNS"); err != nil {
		return runtimeConfig{}, err
	}
	poll, err := strictDuration("NEXUS_WORKER_POLL_INTERVAL", 500*time.Millisecond)
	if err != nil {
		return runtimeConfig{}, err
	}
	jobTimeout, err := strictDuration("NEXUS_JOB_TIMEOUT", 30*time.Second)
	if err != nil {
		return runtimeConfig{}, err
	}
	lease, err := strictDuration("NEXUS_LEASE_DURATION", 30*time.Second)
	if err != nil {
		return runtimeConfig{}, err
	}
	heartbeat, err := strictDuration("NEXUS_HEARTBEAT_INTERVAL", 10*time.Second)
	if err != nil {
		return runtimeConfig{}, err
	}
	drainTimeout, err := strictDuration("NEXUS_WORKER_DRAIN_TIMEOUT", 40*time.Second)
	if err != nil {
		return runtimeConfig{}, err
	}
	if heartbeat >= lease {
		return runtimeConfig{}, errors.New("NEXUS_HEARTBEAT_INTERVAL must be shorter than NEXUS_LEASE_DURATION")
	}
	cfg := runtimeConfig{
		role:               strings.ToLower(strings.TrimSpace(os.Getenv("NEXUS_ROLE"))),
		databaseURL:        strings.TrimSpace(os.Getenv("NEXUS_DATABASE_URL")),
		apiAddress:         configuredAddress(),
		metricsAddr:        strings.TrimSpace(os.Getenv("NEXUS_METRICS_ADDR")),
		workerConcurrency:  envInt("NEXUS_WORKER_CONCURRENCY", defaultWorkerConcurrency),
		maxRequestBytes:    int64(envInt("NEXUS_MAX_REQUEST_BYTES", 64*1024)),
		retentionDays:      envInt("NEXUS_TERMINAL_RETENTION_DAYS", 0),
		maxQueuedJobs:      int64(envInt("NEXUS_MAX_QUEUED_JOBS", 0)),
		workerDrainTimeout: drainTimeout,
		workerPollInterval: poll, jobTimeout: jobTimeout, leaseDuration: lease, heartbeatInterval: heartbeat,
		dbMaxOpen: envInt("NEXUS_DB_MAX_OPEN_CONNS", 20),
		dbMaxIdle: envInt("NEXUS_DB_MAX_IDLE_CONNS", 5),
	}

	if cfg.role == "" {
		cfg.role = "all"
	}

	if cfg.dbMaxOpen < 1 || cfg.dbMaxOpen > 500 {
		return cfg, errors.New("NEXUS_DB_MAX_OPEN_CONNS must be between 1 and 500")
	}
	if cfg.dbMaxIdle < 0 || cfg.dbMaxIdle > cfg.dbMaxOpen {
		return cfg, errors.New("NEXUS_DB_MAX_IDLE_CONNS must be between 0 and NEXUS_DB_MAX_OPEN_CONNS")
	}
	if cfg.workerConcurrency < 1 || cfg.workerConcurrency > 256 {
		return cfg, errors.New("NEXUS_WORKER_CONCURRENCY must be between 1 and 256")
	}
	if cfg.maxRequestBytes < 1024 || cfg.maxRequestBytes > 10*1024*1024 {
		return cfg, errors.New("NEXUS_MAX_REQUEST_BYTES must be between 1024 and 10485760")
	}
	if cfg.maxQueuedJobs < 0 {
		return cfg, errors.New("NEXUS_MAX_QUEUED_JOBS must be zero or greater")
	}
	if cfg.retentionDays < 0 || cfg.retentionDays > 36500 {
		return cfg, errors.New("NEXUS_TERMINAL_RETENTION_DAYS must be between 0 and 36500")
	}
	if cfg.role != "all" && cfg.role != "api" && cfg.role != "worker" {
		return cfg, fmt.Errorf(
			"invalid NEXUS_ROLE %q: expected all, api, or worker",
			cfg.role,
		)
	}

	if cfg.metricsAddr == "" {
		cfg.metricsAddr = defaultMetricsAddress
	}

	if cfg.role != "all" && cfg.databaseURL == "" {
		return cfg, errors.New(
			"NEXUS_DATABASE_URL is required when NEXUS_ROLE is api or worker",
		)
	}

	token, err := loadAPIToken()
	if err != nil {
		return cfg, fmt.Errorf(
			"API authentication configuration: %w",
			err,
		)
	}

	cfg.apiToken = token

	return cfg, nil
}

func openRuntimeStore(cfg runtimeConfig) (
	storage.JobStore,
	func() error,
	string,
	error,
) {
	if cfg.databaseURL != "" {
		store, err := storage.OpenPostgresWithPool(cfg.databaseURL, cfg.dbMaxOpen, cfg.dbMaxIdle)
		if err != nil {
			return nil, nil, "", fmt.Errorf(
				"initialize PostgreSQL: %w",
				err,
			)
		}

		return store, store.Close, "postgresql", nil
	}

	if err := os.MkdirAll("data", 0755); err != nil {
		return nil, nil, "", fmt.Errorf(
			"create data directory: %w",
			err,
		)
	}

	store, err := storage.OpenSQLite("data/nexus.db")
	if err != nil {
		return nil, nil, "", fmt.Errorf(
			"initialize SQLite: %w",
			err,
		)
	}

	return store, store.Close, "sqlite", nil
}

func newWorkerPool(store storage.JobStore, cfg runtimeConfig) *worker.Pool {
	pool := worker.NewPool(store, cfg.workerConcurrency)
	pool.ConfigureTiming(cfg.workerPollInterval, cfg.jobTimeout, cfg.leaseDuration, cfg.heartbeatInterval)

	pool.Register("report_generation", func(
		ctx context.Context,
		payload json.RawMessage,
	) (json.RawMessage, error) {
		var request struct {
			ReportID string `json:"report_id"`
			Format   string `json:"format"`
		}

		if err := json.Unmarshal(payload, &request); err != nil {
			return nil, err
		}
		if request.ReportID == "" || request.Format == "" {
			return nil, errors.New("report_id and format are required")
		}

		result, err := json.Marshal(map[string]any{
			"report_id": request.ReportID,
			"format":    request.Format,
			"message":   "Report generation completed",
		})
		return json.RawMessage(result), err
	})

	return pool
}

// Load configuration, initialize storage, and start the selected process.
func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))
	slog.SetDefault(logger)

	cfg, err := loadRuntimeConfig()
	if err != nil {
		return err
	}

	store, closeStore, backend, err := openRuntimeStore(cfg)
	if err != nil {
		return err
	}

	closeStoreOnExit := true

	defer func() {
		if !closeStoreOnExit {
			slog.Error(
				"database close skipped because workers may still be running",
			)
			return
		}

		if err := closeStore(); err != nil {
			slog.Error("database close failed", "error", err)
		}
	}()

	if limiter, ok := store.(storage.QueueLimitStore); ok {
		limiter.SetMaxQueued(cfg.maxQueuedJobs)
	}
	if limiter, ok := store.(storage.PayloadLimitStore); ok {
		limiter.SetMaxPayloadBytes(cfg.maxRequestBytes)
	}
	stopRetention := startRetentionMaintenance(store, cfg.retentionDays)
	defer stopRetention()

	slog.Info(
		"database initialized",
		"backend", backend,
		"role", cfg.role,
	)

	switch cfg.role {
	case "api":
		return runAPIProcess(store, cfg)

	case "worker":
		safeToClose, err := runWorkerProcess(store, cfg)
		closeStoreOnExit = safeToClose
		return err

	default:
		safeToClose, err := runCombinedProcess(store, cfg)
		closeStoreOnExit = safeToClose
		return err
	}
}

func buildAPIHandler(
	store storage.JobStore,
	token string,
	metricsHandler http.Handler,
) http.Handler {
	server := &Server{store: store, maxRequestBytes: configuredMaxRequestBytes()}

	// Public endpoints.
	protectedMux := http.NewServeMux()
	protectedMux.Handle("GET /metrics", metricsHandler)
	protectedMux.HandleFunc("POST /v1/jobs", server.createJob)
	protectedMux.HandleFunc("GET /v1/jobs", server.listJobs)
	protectedMux.HandleFunc("GET /v1/queue/stats", server.queueStats)
	protectedMux.HandleFunc("GET /v1/jobs/{id}", server.getJob)
	protectedMux.HandleFunc("GET /v1/jobs/dead", server.listDeadJobs)
	protectedMux.HandleFunc("GET /v1/jobs/dead/page", server.listDeadJobsPage)
	protectedMux.HandleFunc("POST /v1/jobs/{id}/retry", server.retryDeadJob)
	protectedMux.HandleFunc("DELETE /v1/jobs/{id}", server.cancelJob)

	// Dashboard assets are public; API and metrics remain protected.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/public/overview", server.publicOverview)
	mux.HandleFunc("GET /v1/public/jobs", server.publicJobs)
	mux.Handle("/v1/", bearerAuth(token, protectedMux))
	mux.Handle("GET /metrics", bearerAuth(token, protectedMux))
	mux.Handle("/", dashboardHandler())

	mux.HandleFunc("GET /healthz", server.health)
	mux.HandleFunc("GET /readyz", server.ready)

	return mux
}

func newHTTPServer(
	address string,
	handler http.Handler,
) *http.Server {
	return &http.Server{
		Addr:              address,
		Handler:           handler,
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
	}
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
}

func shutdownHTTP(server *http.Server) error {
	ctx, cancel := context.WithTimeout(
		context.Background(),
		shutdownTimeout,
	)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		_ = server.Close()
		return fmt.Errorf("HTTP graceful shutdown: %w", err)
	}

	return nil
}

func runAPIProcess(
	store storage.JobStore,
	cfg runtimeConfig,
) error {
	handler := buildAPIHandler(
		store,
		cfg.apiToken,
		queueMetricsHandler(store),
	)

	server := newHTTPServer(cfg.apiAddress, handler)

	return serveUntilSignal(server, "API")
}

func serveUntilSignal(
	server *http.Server,
	service string,
) error {
	ctx, stop := signalContext()
	defer stop()

	serverErr := make(chan error, 1)

	go func() {
		slog.Info(
			service+" server starting",
			"address", server.Addr,
		)

		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr := fmt.Errorf("%s server failed: %w", service, err)

			if shutdownErr := shutdownHTTP(server); shutdownErr != nil {
				return errors.Join(serverErr, shutdownErr)
			}

			return serverErr
		}

		return nil

	case <-ctx.Done():
		slog.Info(service + " shutdown signal received")
		return shutdownHTTP(server)
	}
}

func runCombinedProcess(
	store storage.JobStore,
	cfg runtimeConfig,
) (bool, error) {
	pool := newWorkerPool(store, cfg)

	handler := buildAPIHandler(
		store,
		cfg.apiToken,
		pool.MetricsHandler(),
	)

	server := newHTTPServer(cfg.apiAddress, handler)

	workerCtx, stopWorkers := context.WithCancel(
		context.Background(),
	)

	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)
		pool.RunWithDrain(workerCtx)
	}()

	ctx, stopSignals := signalContext()
	defer stopSignals()

	serverErr := make(chan error, 1)

	go func() {
		slog.Info(
			"API server starting",
			"address", server.Addr,
		)

		serverErr <- server.ListenAndServe()
	}()

	var shutdownErrors []error

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			shutdownErrors = append(
				shutdownErrors,
				fmt.Errorf("HTTP server failed: %w", err),
			)
		}

	case <-ctx.Done():
		slog.Info("shutdown signal received")
	}

	// Drain HTTP requests before stopping workers.
	if err := shutdownHTTP(server); err != nil {
		shutdownErrors = append(shutdownErrors, err)
	}

	stopWorkers()

	if err := waitForWorkerShutdown(
		workerDone,
		cfg.workerDrainTimeout,
	); err != nil {
		shutdownErrors = append(shutdownErrors, err)
		return false, errors.Join(shutdownErrors...)
	}

	slog.Info("all workers stopped")

	return true, errors.Join(shutdownErrors...)
}

func runWorkerProcess(
	store storage.JobStore,
	cfg runtimeConfig,
) (bool, error) {
	pool := newWorkerPool(store, cfg)

	metricsMux := http.NewServeMux()

	metricsMux.HandleFunc(
		"GET /healthz",
		func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, map[string]string{
				"status":  "healthy",
				"service": "nexus-worker",
			})
		},
	)

	metricsMux.HandleFunc(
		"GET /readyz",
		func(w http.ResponseWriter, r *http.Request) {
			if !pool.Ready() {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{
					"status": "not_ready", "service": "nexus-worker", "reason": "worker_pool_not_running",
				})
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()

			_, err := store.QueueStats(ctx)
			if err != nil {
				writeJSON(w, http.StatusServiceUnavailable, map[string]string{
					"status":  "not_ready",
					"service": "nexus-worker",
					"reason":  "storage_unavailable",
				})
				return
			}

			writeJSON(w, http.StatusOK, map[string]string{
				"status":  "ready",
				"service": "nexus-worker",
			})
		},
	)

	metricsMux.Handle(
		"/metrics",
		bearerAuth(cfg.apiToken, pool.MetricsHandler()),
	)

	metricsServer := newHTTPServer(
		cfg.metricsAddr,
		metricsMux,
	)

	workerCtx, stopWorkers := context.WithCancel(
		context.Background(),
	)

	workerDone := make(chan struct{})

	go func() {
		defer close(workerDone)
		pool.RunWithDrain(workerCtx)
	}()

	ctx, stopSignals := signalContext()
	defer stopSignals()

	serverErr := make(chan error, 1)

	go func() {
		slog.Info(
			"worker metrics server starting",
			"address", metricsServer.Addr,
		)

		serverErr <- metricsServer.ListenAndServe()
	}()

	var shutdownErrors []error

	select {
	case err := <-serverErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			shutdownErrors = append(
				shutdownErrors,
				fmt.Errorf(
					"worker metrics server failed: %w",
					err,
				),
			)
		}

	case <-ctx.Done():
		slog.Info("worker shutdown signal received")
	}

	if err := shutdownHTTP(metricsServer); err != nil {
		shutdownErrors = append(shutdownErrors, err)
	}

	stopWorkers()

	if err := waitForWorkerShutdown(
		workerDone,
		cfg.workerDrainTimeout,
	); err != nil {
		shutdownErrors = append(shutdownErrors, err)
		return false, errors.Join(shutdownErrors...)
	}

	slog.Info("all workers stopped")

	return true, errors.Join(shutdownErrors...)
}
