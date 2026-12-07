
package storage

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/dharshini0107/nexus/internal/jobs"
	_ "modernc.org/sqlite"
)

type SQLiteStore struct {
	db *sql.DB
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
			worker_id TEXT
		);
	`)
	if err != nil {
		db.Close()
		return nil, err
	}

	// Add worker_id to databases created by the earlier version.
	if err := ensureWorkerColumn(db); err != nil {
		db.Close()
		return nil, err
	}

	return &SQLiteStore{db: db}, nil
}

func ensureWorkerColumn(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(jobs)`)
	if err != nil {
		return err
	}
	defer rows.Close()

	for rows.Next() {
		var cid, notNull, pk int
		var name, columnType string
		var defaultValue sql.NullString

		if err := rows.Scan(
			&cid, &name, &columnType,
			&notNull, &defaultValue, &pk,
		); err != nil {
			return err
		}

		if name == "worker_id" {
			return rows.Err()
		}
	}

	if err := rows.Err(); err != nil {
		return err
	}

	_, err = db.Exec(`ALTER TABLE jobs ADD COLUMN worker_id TEXT`)
	return err
}

func (s *SQLiteStore) Create(ctx context.Context, job jobs.Job) error {
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO jobs (id, type, payload, status, created_at)
		VALUES (?, ?, ?, ?, ?)
	`,
		job.ID,
		job.Type,
		string(job.Payload),
		job.Status,
		job.CreatedAt.UTC().Format(time.RFC3339Nano),
	)

	return err
}

func (s *SQLiteStore) Get(ctx context.Context, id string) (jobs.Job, error) {
	var job jobs.Job
	var payload, createdAt string

	err := s.db.QueryRowContext(ctx, `
		SELECT id, type, payload, status, created_at
		FROM jobs
		WHERE id = ?
	`, id).Scan(
		&job.ID,
		&job.Type,
		&payload,
		&job.Status,
		&createdAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return jobs.Job{}, ErrNotFound
	}
	if err != nil {
		return jobs.Job{}, err
	}

	job.Payload = []byte(payload)

	job.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return jobs.Job{}, err
	}

	return job, nil
}

// ClaimNext atomically claims the oldest queued job.
func (s *SQLiteStore) ClaimNext(
	ctx context.Context,
	workerID string,
) (jobs.Job, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return jobs.Job{}, err
	}
	defer tx.Rollback()

	var job jobs.Job
	var payload, createdAt string

	err = tx.QueryRowContext(ctx, `
		SELECT id, type, payload, status, created_at
		FROM jobs
		WHERE status = 'queued'
		ORDER BY created_at ASC, id ASC
		LIMIT 1
	`).Scan(
		&job.ID,
		&job.Type,
		&payload,
		&job.Status,
		&createdAt,
	)

	if errors.Is(err, sql.ErrNoRows) {
		return jobs.Job{}, ErrNoJobs
	}
	if err != nil {
		return jobs.Job{}, err
	}

	result, err := tx.ExecContext(ctx, `
		UPDATE jobs
		SET status = 'running', worker_id = ?
		WHERE id = ? AND status = 'queued'
	`, workerID, job.ID)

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

	if err := tx.Commit(); err != nil {
		return jobs.Job{}, err
	}

	job.Payload = []byte(payload)
	job.Status = "running"

	job.CreatedAt, err = time.Parse(time.RFC3339Nano, createdAt)
	if err != nil {
		return jobs.Job{}, err
	}

	return job, nil
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}
