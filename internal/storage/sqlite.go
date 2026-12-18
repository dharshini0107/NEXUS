package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	_ "modernc.org/sqlite"
)

type SQLiteStore struct {
	db              *sql.DB
	maxQueued       int64
	maxPayloadBytes int64
}

func OpenSQLite(path string) (*SQLiteStore, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}

	db.SetMaxOpenConns(1)

	if err := db.Ping(); err != nil {
		db.Close()
		return nil, err
	}

	_, err = db.Exec(`
		PRAGMA journal_mode = WAL;
		PRAGMA busy_timeout = 5000;

		CREATE TABLE IF NOT EXISTS jobs (
			id TEXT PRIMARY KEY,
			type TEXT NOT NULL,
			payload TEXT NOT NULL,
			status TEXT NOT NULL,
			created_at TEXT NOT NULL,
			terminal_at TEXT,
			worker_id TEXT,
			result TEXT,
			error TEXT,
			lease_until INTEGER,
			fencing_token INTEGER NOT NULL DEFAULT 0,
			attempt INTEGER NOT NULL DEFAULT 0,
			max_attempts INTEGER NOT NULL DEFAULT 3,
			scheduled_at INTEGER NOT NULL DEFAULT 0,
			idempotency_key TEXT,
			request_hash TEXT
		);
	`)
	if err != nil {
		db.Close()
		return nil, err
	}

	// Ensure all required columns exist.
	for _, column := range []struct {
		name       string
		definition string
	}{
		{"terminal_at", "TEXT"},
		{"worker_id", "TEXT"},
		{"result", "TEXT"},
		{"error", "TEXT"},
		{"idempotency_key", "TEXT"},
		{"request_hash", "TEXT"},
		{"lease_until", "INTEGER"},
		{"fencing_token", "INTEGER NOT NULL DEFAULT 0"},
		{"attempt", "INTEGER NOT NULL DEFAULT 0"},
		{"max_attempts", "INTEGER NOT NULL DEFAULT 3"},
		{"scheduled_at", "INTEGER NOT NULL DEFAULT 0"},
	} {
		if err := ensureColumn(db, column.name, column.definition); err != nil {
			db.Close()
			return nil, err
		}
	}

	// Create a unique index for idempotency keys.
	_, err = db.Exec(`
		CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_idempotency_key
		ON jobs(idempotency_key);
		CREATE INDEX IF NOT EXISTS idx_jobs_terminal_at_retention
		ON jobs(status, terminal_at);
	`)
	if err != nil {
		db.Close()
		return nil, err
	}

	return &SQLiteStore{db: db}, nil
}

// ensureColumn adds a column if it does not already exist.
func ensureColumn(db *sql.DB, name, definition string) error {
	rows, err := db.Query(`PRAGMA table_info(jobs)`)
	if err != nil {
		return err
	}

	found := false

	for rows.Next() {
		var cid, notNull, pk int
		var columnName, columnType string
		var defaultValue sql.NullString

		if err := rows.Scan(
			&cid, &columnName, &columnType,
			&notNull, &defaultValue, &pk,
		); err != nil {
			rows.Close()
			return err
		}

		if columnName == name {
			found = true
		}
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}

	if err := rows.Close(); err != nil {
		return err
	}

	if found {
		return nil
	}

	_, err = db.Exec(`ALTER TABLE jobs ADD COLUMN ` + name + ` ` + definition)
	return err
}

func (s *SQLiteStore) SetMaxPayloadBytes(limit int64) {
	if limit < 1 {
		limit = 64 * 1024
	}
	s.maxPayloadBytes = limit
}

func (s *SQLiteStore) validatePayload(job jobs.Job) error {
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

func (s *SQLiteStore) SetMaxQueued(limit int64) {
	if limit < 0 {
		limit = 0
	}
	s.maxQueued = limit
}

func (s *SQLiteStore) checkQueueCapacity(ctx context.Context, tx *sql.Tx) error {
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

func (s *SQLiteStore) checkQueueCapacityAfterInsert(ctx context.Context, tx *sql.Tx) error {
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

func (s *SQLiteStore) Create(ctx context.Context, job jobs.Job) error {
	if err := s.validatePayload(job); err != nil {
		return err
	}
	now := time.Now()
	if job.MaxAttempts <= 0 {
		job.MaxAttempts = 3
	}
	if job.ScheduledAt.IsZero() {
		job.ScheduledAt = now
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if job.Status == "queued" {
		if err := s.checkQueueCapacity(ctx, tx); err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO jobs (id,type,payload,status,created_at,attempt,max_attempts,scheduled_at) VALUES (?,?,?,?,?,?,?,?)`, job.ID, job.Type, string(job.Payload), job.Status, job.CreatedAt.UTC().Format(time.RFC3339Nano), job.Attempt, job.MaxAttempts, job.ScheduledAt.UnixMilli())
	if err != nil {
		return err
	}
	return tx.Commit()
}

// CreateIdempotent atomically creates a job using an idempotency key.
// If the key already exists with the same fingerprint, the existing job
// is returned. If the fingerprint differs, ErrIdempotencyConflict is returned.
func (s *SQLiteStore) CreateIdempotent(
	ctx context.Context,
	job jobs.Job,
	key string,
	fingerprint string,
	validateSchedule bool,
) (jobs.Job, bool, error) {
	if err := s.validatePayload(job); err != nil {
		return jobs.Job{}, false, err
	}
	now := time.Now()

	if job.MaxAttempts <= 0 {
		job.MaxAttempts = 3
	}

	if job.ScheduledAt.IsZero() {
		job.ScheduledAt = now
	}

	if job.CreatedAt.IsZero() {
		job.CreatedAt = now
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return jobs.Job{}, false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `
		INSERT INTO jobs (
			id, type, payload, status, created_at,
			attempt, max_attempts, scheduled_at,
			idempotency_key, request_hash
		)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(idempotency_key) DO NOTHING
	`,
		job.ID,
		job.Type,
		string(job.Payload),
		job.Status,
		job.CreatedAt.UTC().Format(time.RFC3339Nano),
		job.Attempt,
		job.MaxAttempts,
		job.ScheduledAt.UnixMilli(),
		key,
		fingerprint,
	)
	if err != nil {
		return jobs.Job{}, false, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return jobs.Job{}, false, err
	}

	if affected == 1 {
		if job.Status == "queued" {
			if err := s.checkQueueCapacityAfterInsert(ctx, tx); err != nil {
				return jobs.Job{}, false, err
			}
		}
		// Validate only newly created jobs. A replay must return
		// the original job even if its scheduled time has passed.
		if validateSchedule && job.ScheduledAt.Before(now) {
			return jobs.Job{}, false, ErrScheduledInPast
		}

		if err := tx.Commit(); err != nil {
			return jobs.Job{}, false, err
		}

		return job, true, nil
	}

	var existingID, existingFingerprint string

	err = tx.QueryRowContext(ctx, `
		SELECT id, request_hash
		FROM jobs
		WHERE idempotency_key = ?
	`, key).Scan(&existingID, &existingFingerprint)

	if err != nil {
		return jobs.Job{}, false, err
	}

	if err := tx.Commit(); err != nil {
		return jobs.Job{}, false, err
	}

	if existingFingerprint != fingerprint {
		return jobs.Job{}, false, ErrIdempotencyConflict
	}

	existing, err := s.Get(ctx, existingID)
	if err != nil {
		return jobs.Job{}, false, err
	}

	return existing, false, nil
}

func (s *SQLiteStore) Get(ctx context.Context, id string) (jobs.Job, error) {
	var job jobs.Job
	var payload, createdAt string
	var terminalAt sql.NullString
	var result, failure sql.NullString
	var workerID sql.NullString
	var leaseUntil sql.NullInt64
	var scheduledAt int64

	err := s.db.QueryRowContext(ctx, `
		SELECT
			id, type, payload, status, created_at, terminal_at,
			result, error, worker_id, lease_until, fencing_token,
			attempt, max_attempts, scheduled_at
		FROM jobs
		WHERE id = ?
	`, id).Scan(
		&job.ID,
		&job.Type,
		&payload,
		&job.Status,
		&createdAt,
		&terminalAt,
		&result,
		&failure,
		&workerID,
		&leaseUntil,
		&job.FencingToken,
		&job.Attempt,
		&job.MaxAttempts,
		&scheduledAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return jobs.Job{}, ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, err
	}

	if scheduledAt > 0 {
		job.ScheduledAt = time.UnixMilli(scheduledAt)
	}
	job.Payload = []byte(payload)

	if result.Valid {
		job.Result = []byte(result.String)
	}

	if failure.Valid {
		job.Error = failure.String
	}

	if workerID.Valid {
		job.WorkerID = workerID.String
	}

	if leaseUntil.Valid {
		job.LeaseUntil = leaseUntil.Int64
	}

	job.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return jobs.Job{}, err
	}

	if terminalAt.Valid {
		job.TerminalAt, err = time.Parse(time.RFC3339Nano, terminalAt.String)
		if err != nil {
			return jobs.Job{}, err
		}
	}
	return job, nil
}

func (s *SQLiteStore) ClaimNext(
	ctx context.Context,
	workerID string,
	leaseDuration time.Duration,
) (jobs.Job, error) {
	if workerID == "" {
		return jobs.Job{}, errors.New("worker ID cannot be empty")
	}

	if leaseDuration < time.Millisecond {
		return jobs.Job{}, errors.New("lease duration must be at least 1ms")
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return jobs.Job{}, err
	}
	defer tx.Rollback()

	now := time.Now().UnixMilli()
	leaseUntil := now + leaseDuration.Milliseconds()

	_, err = tx.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'dead',
		    terminal_at = COALESCE(terminal_at, ?),
		    error = COALESCE(error, 'lease expired; maximum attempts reached'),
		    worker_id = NULL,
		    lease_until = NULL
		WHERE status = 'running'
		  AND lease_until <= ?
		  AND attempt >= max_attempts
	`, time.Now().UTC().Format(time.RFC3339Nano), now)
	if err != nil {
		return jobs.Job{}, err
	}

	var job jobs.Job
	var payload, createdAt string
	var scheduledAt int64

	err = tx.QueryRowContext(ctx, `
		SELECT id, type, payload, status, created_at,
		       attempt, max_attempts, scheduled_at
		FROM jobs
		WHERE (
			(status = 'queued' AND scheduled_at <= ?)
			OR
			(status = 'running' AND (lease_until IS NULL OR lease_until <= ?))
		)
		AND attempt < max_attempts
		ORDER BY scheduled_at ASC, created_at ASC, id ASC
		LIMIT 1
	`, now, now).Scan(
		&job.ID,
		&job.Type,
		&payload,
		&job.Status,
		&createdAt,
		&job.Attempt,
		&job.MaxAttempts,
		&scheduledAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		if commitErr := tx.Commit(); commitErr != nil {
			return jobs.Job{}, commitErr
		}

		return jobs.Job{}, ErrNoJobs
	}

	if err != nil {
		return jobs.Job{}, err
	}

	result, err := tx.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'running',
		    worker_id = ?,
		    lease_until = ?,
		    fencing_token = fencing_token + 1,
		    attempt = attempt + 1
		WHERE id = ?
		  AND attempt = ?
		  AND (
			(status = 'queued' AND scheduled_at <= ?)
			OR
			(status = 'running' AND (lease_until IS NULL OR lease_until <= ?))
		  )
	`, workerID, leaseUntil, job.ID, job.Attempt, now, now)

	if err != nil {
		return jobs.Job{}, err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return jobs.Job{}, err
	}

	if affected != 1 {
		return jobs.Job{}, ErrNoJobs
	}

	err = tx.QueryRowContext(ctx, `
		SELECT fencing_token, attempt
		FROM jobs
		WHERE id = ?
	`, job.ID).Scan(&job.FencingToken, &job.Attempt)

	if err != nil {
		return jobs.Job{}, err
	}

	if err := tx.Commit(); err != nil {
		return jobs.Job{}, err
	}

	job.Payload = []byte(payload)
	job.Status = "running"
	job.WorkerID = workerID
	job.LeaseUntil = leaseUntil

	job.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return jobs.Job{}, err
	}

	job.ScheduledAt = time.UnixMilli(scheduledAt)

	return job, nil
}

// Heartbeat extends an active job's lease.
// An expired lease cannot be revived.
func (s *SQLiteStore) Heartbeat(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
	leaseDuration time.Duration,
) error {
	if leaseDuration < time.Millisecond {
		return errors.New("lease duration must be at least 1ms")
	}

	now := time.Now().UnixMilli()
	newLeaseUntil := time.Now().Add(leaseDuration).UnixMilli()

	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET lease_until = ?
		WHERE id = ?
		  AND status = 'running'
		  AND worker_id = ?
		  AND fencing_token = ?
		  AND lease_until > ?
	`, newLeaseUntil, id, workerID, fencingToken, now)

	if err != nil {
		return err
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}

	if affected != 1 {
		return ErrOwnershipLost
	}

	return nil
}

// Complete marks a job completed only if ownership is still valid.
func (s *SQLiteStore) Complete(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
	result []byte,
) error {
	if !json.Valid(result) {
		return errors.New("result must be valid JSON")
	}

	now := time.Now().UnixMilli()

	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'completed',
		    terminal_at = ?,
		    result = ?,
		    error = NULL,
		    worker_id = NULL,
		    lease_until = NULL
		WHERE id = ?
		  AND status = 'running'
		  AND worker_id = ?
		  AND fencing_token = ?
		  AND lease_until > ?
	`, time.Now().UTC().Format(time.RFC3339Nano), string(result), id, workerID, fencingToken, now)

	if err != nil {
		return err
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}

	if affected != 1 {
		return ErrOwnershipLost
	}

	return nil
}

func (s *SQLiteStore) Fail(
	ctx context.Context,
	id string,
	workerID string,
	fencingToken int64,
	reason string,
) error {
	now := time.Now().UnixMilli()

	res, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = CASE
		        WHEN attempt < max_attempts THEN 'queued'
		        ELSE 'dead'
		    END,
		    terminal_at = CASE WHEN attempt < max_attempts THEN NULL ELSE ? END,
		    error = ?,
		    worker_id = NULL,
		    lease_until = NULL,
		    scheduled_at = CASE
		        WHEN attempt < max_attempts
		        THEN ? + (1000 * (1 << MIN(attempt - 1, 6)))
		        ELSE scheduled_at
		    END
		WHERE id = ?
		  AND status = 'running'
		  AND worker_id = ?
		  AND fencing_token = ?
		  AND lease_until > ?
	`, time.Now().UTC().Format(time.RFC3339Nano), reason, now, id, workerID, fencingToken, now)

	if err != nil {
		return err
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return err
	}

	if affected != 1 {
		return ErrOwnershipLost
	}

	return nil
}

func (s *SQLiteStore) Cancel(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'cancelled',
		    terminal_at = ?,
		    worker_id = NULL,
		    lease_until = NULL
		WHERE id = ?
		  AND status IN ('queued', 'running')
	`, time.Now().UTC().Format(time.RFC3339Nano), id)

	if err != nil {
		return err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if affected == 1 {
		return nil
	}

	_, err = s.Get(ctx, id)

	if errors.Is(err, ErrNotFound) {
		return ErrNotFound
	}

	if err != nil {
		return err
	}

	return ErrNotCancellable
}

func (s *SQLiteStore) ListDead(ctx context.Context, limit int) ([]jobs.Job, error) {
	if limit <= 0 || limit > 100 {
		limit = 50
	}

	rows, err := s.db.QueryContext(ctx, `
		SELECT id
		FROM jobs
		WHERE status = 'dead'
		ORDER BY created_at DESC
		LIMIT ?
	`, limit)

	if err != nil {
		return nil, err
	}

	var ids []string

	for rows.Next() {
		var id string

		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}

		ids = append(ids, id)
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}

	if err := rows.Close(); err != nil {
		return nil, err
	}

	// Close the query before calling Get because SQLiteStore
	// uses a single database connection.
	result := make([]jobs.Job, 0, len(ids))

	for _, id := range ids {
		job, err := s.Get(ctx, id)
		if err != nil {
			return nil, err
		}

		result = append(result, job)
	}

	return result, nil
}

func (s *SQLiteStore) RetryDead(ctx context.Context, id string) error {
	result, err := s.db.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'queued',
		    terminal_at = NULL,
		    attempt = 0,
		    error = NULL,
		    worker_id = NULL,
		    lease_until = NULL,
		    scheduled_at = ?
		WHERE id = ? AND status = 'dead'
	`, time.Now().UTC().UnixMilli(), id)

	if err != nil {
		return err
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return err
	}

	if affected == 1 {
		return nil
	}

	_, err = s.Get(ctx, id)

	if errors.Is(err, ErrNotFound) {
		return ErrNotFound
	}

	if err != nil {
		return err
	}

	return ErrNotRetryable
}

func (s *SQLiteStore) QueueStats(ctx context.Context) (QueueStats, error) {
	now := time.Now().UTC().UnixMilli()

	var stats QueueStats
	var oldestQueued sql.NullInt64

	err := s.db.QueryRowContext(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN status = 'queued' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'dead' THEN 1 ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END), 0),
			MIN(CASE
				WHEN status = 'queued' AND scheduled_at <= ?
				THEN scheduled_at
			END)
		FROM jobs
	`, now).Scan(
		&stats.Queued,
		&stats.Running,
		&stats.Completed,
		&stats.Dead,
		&stats.Cancelled,
		&oldestQueued,
	)

	if err != nil {
		return QueueStats{}, err
	}

	if oldestQueued.Valid {
		waitMillis := now - oldestQueued.Int64

		if waitMillis > 0 {
			stats.OldestQueuedWaitSeconds = float64(waitMillis) / 1000
		}
	}

	return stats, nil
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

// PurgeTerminalBefore removes a bounded batch of terminal jobs older than cutoff, measured from terminal transition time. Legacy terminal rows with unknown terminal_at are retained.
func (s *SQLiteStore) PurgeTerminalBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if limit <= 0 || limit > 10000 {
		limit = 1000
	}
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM jobs WHERE id IN (
			SELECT id FROM jobs
			WHERE status IN ('completed', 'dead', 'cancelled')
			AND terminal_at IS NOT NULL
		    AND julianday(terminal_at) < julianday(?) ORDER BY terminal_at LIMIT ?
		)`, cutoff.UTC().Format(time.RFC3339Nano), limit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// ListDeadPage returns dead jobs in descending creation order using a stable keyset cursor.
func (s *SQLiteStore) ListDeadPage(ctx context.Context, limit int, beforeCreatedAt *time.Time, beforeID string) ([]jobs.Job, error) {
	if limit <= 0 || limit > 101 {
		limit = 50
	}
	query := `SELECT id FROM jobs WHERE status = 'dead'`
	args := []any{}
	if beforeCreatedAt != nil {
		query += ` AND (julianday(created_at) < julianday(?) OR (julianday(created_at) = julianday(?) AND id < ?))`
		stamp := beforeCreatedAt.UTC().Format(time.RFC3339Nano)
		args = append(args, stamp, stamp, beforeID)
	}
	query += ` ORDER BY julianday(created_at) DESC, id DESC LIMIT ?`
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	result := make([]jobs.Job, 0, len(ids))
	for _, id := range ids {
		job, err := s.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		result = append(result, job)
	}
	return result, nil
}
