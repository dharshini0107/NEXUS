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
	role        string
	databaseURL string
	apiAddress  string
	metricsAddr string
	apiToken    string
}

func loadRuntimeConfig() (runtimeConfig, error) {
	cfg := runtimeConfig{
		role:        strings.ToLower(strings.TrimSpace(os.Getenv("NEXUS_ROLE"))),
		databaseURL: strings.TrimSpace(os.Getenv("NEXUS_DATABASE_URL")),
		apiAddress:  configuredAddress(),
		metricsAddr: strings.TrimSpace(os.Getenv("NEXUS_METRICS_ADDR")),
	}

	if cfg.role == "" {
		cfg.role = "all"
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
		store, err := storage.OpenPostgres(cfg.databaseURL)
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

func newWorkerPool(store storage.JobStore) *worker.Pool {
	pool := worker.NewPool(store, defaultWorkerConcurrency)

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
	server := &Server{store: store}

	// Public endpoints.
	protectedMux := http.NewServeMux()
	protectedMux.Handle("GET /metrics", metricsHandler)
	protectedMux.HandleFunc("POST /v1/jobs", server.createJob)
	protectedMux.HandleFunc("GET /v1/jobs/{id}", server.getJob)
	protectedMux.HandleFunc("GET /v1/jobs/dead", server.listDeadJobs)
	protectedMux.HandleFunc("POST /v1/jobs/{id}/retry", server.retryDeadJob)
	protectedMux.HandleFunc("DELETE /v1/jobs/{id}", server.cancelJob)

	// All routes except explicitly registered public routes require auth.
	mux := http.NewServeMux()
	mux.Handle("/", bearerAuth(token, protectedMux))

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
	pool := newWorkerPool(store)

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
		pool.Run(workerCtx)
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
		shutdownTimeout,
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
	pool := newWorkerPool(store)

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
		pool.Run(workerCtx)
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
		shutdownTimeout,
	); err != nil {
		shutdownErrors = append(shutdownErrors, err)
		return false, errors.Join(shutdownErrors...)
	}

	slog.Info("all workers stopped")

	return true, errors.Join(shutdownErrors...)
}
