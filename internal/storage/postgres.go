package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	_ "github.com/jackc/pgx/v5/stdlib"
)

type PostgresStore struct {
	db              *sql.DB
	maxQueued       int64
	maxPayloadBytes int64
}

var _ JobStore = (*PostgresStore)(nil)

type rowScanner interface {
	Scan(dest ...any) error
}

func OpenPostgres(dsn string) (*PostgresStore, error) { return OpenPostgresWithPool(dsn, 20, 5) }

func OpenPostgresWithPool(dsn string, maxOpen, maxIdle int) (*PostgresStore, error) {
	if strings.TrimSpace(dsn) == "" {
		return nil, errors.New("postgres DSN is required")
	}

	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open postgres: %w", err)
	}

	if maxOpen < 1 {
		maxOpen = 1
	}
	if maxIdle < 0 {
		maxIdle = 0
	}
	if maxIdle > maxOpen {
		maxIdle = maxOpen
	}
	db.SetMaxOpenConns(maxOpen)
	db.SetMaxIdleConns(maxIdle)
	db.SetConnMaxLifetime(30 * time.Minute)
	db.SetConnMaxIdleTime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	statements := []string{
		`CREATE TABLE IF NOT EXISTS jobs (
			id TEXT PRIMARY KEY,
			type TEXT NOT NULL,
			payload JSONB NOT NULL,
			status TEXT NOT NULL,
			created_at TIMESTAMPTZ NOT NULL,
			terminal_at TIMESTAMPTZ,
			worker_id TEXT,
			result JSONB,
			error TEXT,
			lease_until BIGINT,
			fencing_token BIGINT NOT NULL DEFAULT 0,
			attempt INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 3,
			scheduled_at BIGINT NOT NULL DEFAULT 0,
			idempotency_key TEXT UNIQUE,
			request_hash TEXT
		)`,
		`ALTER TABLE jobs ADD COLUMN IF NOT EXISTS terminal_at TIMESTAMPTZ`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_claim
		 ON jobs (status, scheduled_at, created_at)`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_expired_lease
		 ON jobs (lease_until) WHERE status = 'running'`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_dead
		 ON jobs (created_at DESC) WHERE status = 'dead'`,
		`CREATE INDEX IF NOT EXISTS idx_jobs_terminal_at_retention
		 ON jobs (status, terminal_at) WHERE status IN ('completed', 'dead', 'cancelled')`,
	}

	for _, statement := range statements {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			db.Close()
			return nil, fmt.Errorf("initialize postgres schema: %w", err)
		}
	}

	return &PostgresStore{db: db}, nil
}

func (s *PostgresStore) Close() error {
	return s.db.Close()
}

func prepareJob(job jobs.Job) jobs.Job {
	now := time.Now()

	if job.MaxAttempts <= 0 {
		job.MaxAttempts = 3
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	if job.ScheduledAt.IsZero() {
		job.ScheduledAt = now
	}
	return job
}

func scanPostgresJob(row rowScanner) (jobs.Job, error) {
	var job jobs.Job
	var payload, result []byte
	var workerID, jobError sql.NullString
	var leaseUntil sql.NullInt64
	var createdAt time.Time
	var terminalAt sql.NullTime
	var scheduledAt int64

	err := row.Scan(
		&job.ID,
		&job.Type,
		&payload,
		&job.Status,
		&createdAt,
		&terminalAt,
		&workerID,
		&result,
		&jobError,
		&leaseUntil,
		&job.FencingToken,
		&job.Attempt,
		&job.MaxAttempts,
		&scheduledAt,
	)
	if err != nil {
		return jobs.Job{}, err
	}

	job.Payload = json.RawMessage(payload)
	if len(result) > 0 {
		job.Result = json.RawMessage(result)
	}
	if workerID.Valid {
		job.WorkerID = workerID.String
	}
	if jobError.Valid {
		job.Error = jobError.String
	}
	if leaseUntil.Valid {
		job.LeaseUntil = leaseUntil.Int64
	}

	job.CreatedAt = createdAt
	if terminalAt.Valid {
		job.TerminalAt = terminalAt.Time
	}
	if scheduledAt > 0 {
		job.ScheduledAt = time.UnixMilli(scheduledAt)
	}

	return job, nil
}

const postgresJobColumns = `
id, type, payload, status, created_at, terminal_at, worker_id,
result, error, lease_until, fencing_token, attempt,
max_attempts, scheduled_at
`

func (s *PostgresStore) SetMaxPayloadBytes(limit int64) {
	if limit < 1 {
		limit = 64 * 1024
	}
	s.maxPayloadBytes = limit
}

func (s *PostgresStore) validatePayload(job jobs.Job) error {
	limit := s.maxPayloadBytes
	if limit <= 0 {
		limit = 64 * 1024
	}
	if int64(len(job.Payload)) > limit {
		return ErrPayloadTooLarge
	}
	if !json.Valid(job.Payload) {
		return errors.New("job payload must be valid JSON")
	}
	return nil
}

func (s *PostgresStore) SetMaxQueued(limit int64) {
	if limit < 0 {
		limit = 0
	}
	s.maxQueued = limit
}

func (s *PostgresStore) lockAdmission(ctx context.Context, tx *sql.Tx) error {
	if s.maxQueued <= 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(731942018)`); err != nil {
		return err
	}
	return nil
}

func (s *PostgresStore) checkQueueCapacity(ctx context.Context, tx *sql.Tx) error {
	if s.maxQueued <= 0 {
		return nil
	}
	var queued int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE status = 'queued'`).Scan(&queued); err != nil {
		return err
	}
	if queued >= s.maxQueued {
		return ErrQueueFull
	}
	return nil
}

func (s *PostgresStore) checkQueueCapacityAfterInsert(ctx context.Context, tx *sql.Tx) error {
	if s.maxQueued <= 0 {
		return nil
	}
	var queued int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM jobs WHERE status = 'queued'`).Scan(&queued); err != nil {
		return err
	}
	if queued > s.maxQueued {
		return ErrQueueFull
	}
	return nil
}

func (s *PostgresStore) Create(ctx context.Context, job jobs.Job) error {
	if err := s.validatePayload(job); err != nil {
		return err
	}
	job = prepareJob(job)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := s.lockAdmission(ctx, tx); err != nil {
		return err
	}
	if job.Status == "queued" {
		if err := s.checkQueueCapacity(ctx, tx); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO jobs (id,type,payload,status,created_at,terminal_at,worker_id,result,error,lease_until,fencing_token,attempt,max_attempts,scheduled_at) VALUES ($1,$2,$3,$4,$5,NULL,NULL,NULL,NULL,NULL,$6,$7,$8,$9)`, job.ID, job.Type, []byte(job.Payload), job.Status, job.CreatedAt, job.FencingToken, job.Attempt, job.MaxAttempts, job.ScheduledAt.UnixMilli())
	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}
	return tx.Commit()
}

func (s *PostgresStore) CreateIdempotent(
	ctx context.Context,
	job jobs.Job,
	key, fingerprint string,
	validateSchedule bool,
) (jobs.Job, bool, error) {
	if err := s.validatePayload(job); err != nil {
		return jobs.Job{}, false, err
	}
	requestedScheduledAt := job.ScheduledAt
	scheduleWasProvided := !requestedScheduledAt.IsZero()

	job = prepareJob(job)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return jobs.Job{}, false, err
	}
	defer tx.Rollback()
	if err := s.lockAdmission(ctx, tx); err != nil {
		return jobs.Job{}, false, err
	}

	result, err := tx.ExecContext(ctx, `
INSERT INTO jobs (
	id, type, payload, status, created_at, terminal_at, worker_id,
	result, error, lease_until, fencing_token, attempt,
	max_attempts, scheduled_at, idempotency_key, request_hash
) VALUES (
	$1, $2, $3, $4, $5, NULL,
	NULL, NULL, NULL, NULL, $6, $7, $8, $9, $10, $11
)
ON CONFLICT (idempotency_key) DO NOTHING`,
		job.ID,
		job.Type,
		[]byte(job.Payload),
		job.Status,
		job.CreatedAt,
		job.FencingToken,
		job.Attempt,
		job.MaxAttempts,
		job.ScheduledAt.UnixMilli(),
		key,
		fingerprint,
	)
	if err != nil {
		return jobs.Job{}, false, fmt.Errorf("insert idempotent job: %w", err)
	}

	inserted, err := result.RowsAffected()
	if err != nil {
		return jobs.Job{}, false, err
	}

	if inserted == 1 {
		if job.Status == "queued" {
			if err := s.checkQueueCapacityAfterInsert(ctx, tx); err != nil {
				return jobs.Job{}, false, err
			}
		}
		if validateSchedule &&
			scheduleWasProvided &&
			requestedScheduledAt.Before(time.Now()) {
			return jobs.Job{}, false, ErrScheduledInPast
		}
		if err := tx.Commit(); err != nil {
			return jobs.Job{}, false, err
		}
		return job, true, nil
	}

	var existingID, existingHash string
	err = tx.QueryRowContext(ctx, `
SELECT id, request_hash
FROM jobs
WHERE idempotency_key = $1`, key).Scan(&existingID, &existingHash)
	if err != nil {
		return jobs.Job{}, false, fmt.Errorf("read idempotency record: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return jobs.Job{}, false, err
	}

	if existingHash != fingerprint {
		return jobs.Job{}, false, ErrIdempotencyConflict
	}

	existing, err := s.Get(ctx, existingID)
	if err != nil {
		return jobs.Job{}, false, err
	}
	return existing, false, nil
}

func (s *PostgresStore) Get(ctx context.Context, id string) (jobs.Job, error) {
	job, err := scanPostgresJob(s.db.QueryRowContext(
		ctx,
		`SELECT `+postgresJobColumns+` FROM jobs WHERE id = $1`,
		id,
	))
	if errors.Is(err, sql.ErrNoRows) {
		return jobs.Job{}, ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, fmt.Errorf("get job: %w", err)
	}
	return job, nil
}

func (s *PostgresStore) ClaimNext(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (jobs.Job, error) {
	if strings.TrimSpace(workerID) == "" {
		return jobs.Job{}, errors.New("worker ID is required")
	}
	if leaseDuration < time.Millisecond {
		return jobs.Job{}, errors.New("lease duration must be at least 1ms")
	}

	leaseMillis := leaseDuration.Milliseconds()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return jobs.Job{}, err
	}
	defer tx.Rollback()

	_, err = tx.ExecContext(ctx, `
UPDATE jobs
SET status = 'dead',
    terminal_at = COALESCE(terminal_at, clock_timestamp()),
    worker_id = NULL,
    lease_until = NULL,
    error = COALESCE(error, 'maximum attempts exceeded after lease expiry')
WHERE status = 'running'
  AND lease_until <= FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
  AND attempt >= max_attempts`)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("expire exhausted jobs: %w", err)
	}

	job, err := scanPostgresJob(tx.QueryRowContext(ctx, `
SELECT `+postgresJobColumns+`
FROM jobs
WHERE (
	(status = 'queued'
	 AND scheduled_at <= FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT)
	OR
	(status = 'running'
	 AND lease_until <= FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT)
)
AND attempt < max_attempts
ORDER BY scheduled_at ASC, created_at ASC, id ASC
LIMIT 1
FOR UPDATE SKIP LOCKED`))

	if errors.Is(err, sql.ErrNoRows) {
		if commitErr := tx.Commit(); commitErr != nil {
			return jobs.Job{}, fmt.Errorf("commit expired-job cleanup: %w", commitErr)
		}
		return jobs.Job{}, ErrNoJobs
	}
	if err != nil {
		return jobs.Job{}, fmt.Errorf("select job to claim: %w", err)
	}

	err = tx.QueryRowContext(ctx, `
UPDATE jobs
SET status = 'running',
    worker_id = $1,
    lease_until =
        FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT + $2,
    fencing_token = fencing_token + 1,
    attempt = attempt + 1
WHERE id = $3
RETURNING fencing_token, attempt, lease_until`,
		workerID,
		leaseMillis,
		job.ID,
	).Scan(&job.FencingToken, &job.Attempt, &job.LeaseUntil)
	if err != nil {
		return jobs.Job{}, fmt.Errorf("claim job: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return jobs.Job{}, fmt.Errorf("commit job claim: %w", err)
	}

	job.Status = "running"
	job.WorkerID = workerID

	return job, nil
}

func (s *PostgresStore) Heartbeat(
	ctx context.Context,
	id, workerID string,
	fencingToken int64,
	leaseDuration time.Duration,
) error {
	if leaseDuration < time.Millisecond {
		return errors.New("lease duration must be at least 1ms")
	}

	result, err := s.db.ExecContext(ctx, `
UPDATE jobs
SET lease_until =
    FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT + $1
WHERE id = $2
  AND status = 'running'
  AND worker_id = $3
  AND fencing_token = $4
  AND lease_until > FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT`,
		leaseDuration.Milliseconds(),
		id,
		workerID,
		fencingToken,
	)
	if err != nil {
		return fmt.Errorf("heartbeat job: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrOwnershipLost
	}

	return nil
}

func (s *PostgresStore) Complete(
	ctx context.Context,
	id, workerID string,
	fencingToken int64,
	resultJSON []byte,
) error {
	if !json.Valid(resultJSON) {
		return errors.New("result must be valid JSON")
	}

	result, err := s.db.ExecContext(ctx, `
UPDATE jobs
SET status = 'completed',
    terminal_at = clock_timestamp(),
    result = $1,
    error = NULL,
    worker_id = NULL,
    lease_until = NULL
WHERE id = $2
  AND status = 'running'
  AND worker_id = $3
  AND fencing_token = $4
  AND lease_until > FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT`,
		resultJSON,
		id,
		workerID,
		fencingToken,
	)
	if err != nil {
		return fmt.Errorf("complete job: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrOwnershipLost
	}

	return nil
}

func (s *PostgresStore) Fail(
	ctx context.Context,
	id, workerID string,
	fencingToken int64,
	reason string,
) error {
	result, err := s.db.ExecContext(ctx, `
UPDATE jobs
SET status = CASE
        WHEN attempt < max_attempts THEN 'queued'
        ELSE 'dead'
    END,
    terminal_at = CASE WHEN attempt < max_attempts THEN NULL ELSE clock_timestamp() END,
    error = $1,
    worker_id = NULL,
    lease_until = NULL,
    scheduled_at = CASE
        WHEN attempt < max_attempts
        THEN FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT
             + (1000::BIGINT * (1::BIGINT << LEAST(attempt - 1, 6)))
        ELSE scheduled_at
    END
WHERE id = $2
  AND status = 'running'
  AND worker_id = $3
  AND fencing_token = $4
  AND lease_until > FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT`,
		reason,
		id,
		workerID,
		fencingToken,
	)
	if err != nil {
		return fmt.Errorf("fail job: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected != 1 {
		return ErrOwnershipLost
	}

	return nil
}

func (s *PostgresStore) Cancel(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `
UPDATE jobs
SET status = 'cancelled',
    terminal_at = clock_timestamp(),
    worker_id = NULL,
    lease_until = NULL
WHERE id = $1
  AND status IN ('queued', 'running')`, id)
	if err != nil {
		return fmt.Errorf("cancel job: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 1 {
		return nil
	}

	var exists bool
	err = s.db.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM jobs WHERE id = $1)`, id,
	).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	return ErrNotCancellable
}

func (s *PostgresStore) ListDead(ctx context.Context, limit int) ([]jobs.Job, error) {
	if limit <= 0 {
		limit = 50
	}
	if limit > 100 {
		limit = 100
	}

	rows, err := s.db.QueryContext(ctx, `
SELECT `+postgresJobColumns+`
FROM jobs
WHERE status = 'dead'
ORDER BY created_at DESC
LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead jobs: %w", err)
	}
	defer rows.Close()

	var result []jobs.Job
	for rows.Next() {
		job, err := scanPostgresJob(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

func (s *PostgresStore) RetryDead(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `
UPDATE jobs
SET status = 'queued',
    terminal_at = NULL,
    attempt = 0,
    error = NULL,
    worker_id = NULL,
    lease_until = NULL,
    scheduled_at = $1
WHERE id = $2 AND status = 'dead'`,
		time.Now().UnixMilli(), id,
	)
	if err != nil {
		return fmt.Errorf("retry dead job: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if affected == 1 {
		return nil
	}

	var exists bool
	err = s.db.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM jobs WHERE id = $1)`, id,
	).Scan(&exists)
	if err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	return ErrNotRetryable
}

func (s *PostgresStore) QueueStats(ctx context.Context) (QueueStats, error) {
	now := time.Now().UnixMilli()
	var stats QueueStats
	var oldest sql.NullInt64

	err := s.db.QueryRowContext(ctx, `
SELECT
	COUNT(*) FILTER (WHERE status = 'queued'),
	COUNT(*) FILTER (WHERE status = 'running'),
	COUNT(*) FILTER (WHERE status = 'completed'),
	COUNT(*) FILTER (WHERE status = 'dead'),
	COUNT(*) FILTER (WHERE status = 'cancelled'),
	MIN(scheduled_at) FILTER (
		WHERE status = 'queued' AND scheduled_at <= $1
	)
FROM jobs`, now).Scan(
		&stats.Queued,
		&stats.Running,
		&stats.Completed,
		&stats.Dead,
		&stats.Cancelled,
		&oldest,
	)
	if err != nil {
		return QueueStats{}, fmt.Errorf("read queue stats: %w", err)
	}

	if oldest.Valid {
		stats.OldestQueuedWaitSeconds =
			float64(now-oldest.Int64) / 1000
	}
	return stats, nil
}

// PurgeTerminalBefore removes a bounded batch of terminal jobs older than cutoff, measured from terminal transition time. Legacy terminal rows with unknown terminal_at are retained.
func (s *PostgresStore) PurgeTerminalBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if limit <= 0 || limit > 10000 {
		limit = 1000
	}
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM jobs WHERE id IN (
			SELECT id FROM jobs
			WHERE status IN ('completed', 'dead', 'cancelled')
			AND terminal_at IS NOT NULL
		    AND terminal_at < $1 ORDER BY terminal_at LIMIT $2
		)`, cutoff.UTC(), limit)
	if err != nil {
		return 0, fmt.Errorf("purge terminal jobs: %w", err)
	}
	return result.RowsAffected()
}

// ListDeadPage returns dead jobs in descending creation order using a stable keyset cursor.
func (s *PostgresStore) ListDeadPage(ctx context.Context, limit int, beforeCreatedAt *time.Time, beforeID string) ([]jobs.Job, error) {
	if limit <= 0 || limit > 101 {
		limit = 50
	}
	query := `SELECT ` + postgresJobColumns + ` FROM jobs WHERE status = 'dead'`
	args := []any{}
	if beforeCreatedAt != nil {
		query += ` AND (created_at, id) < ($1, $2)`
		args = append(args, beforeCreatedAt.UTC(), beforeID)
	}
	query += fmt.Sprintf(` ORDER BY created_at DESC, id DESC LIMIT $%d`, len(args)+1)
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list dead job page: %w", err)
	}
	defer rows.Close()
	result := make([]jobs.Job, 0, limit)
	for rows.Next() {
		job, err := scanPostgresJob(rows)
		if err != nil {
			return nil, err
		}
		result = append(result, job)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
