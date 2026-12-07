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

	// SQLite is initially configured for one connection.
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
			created_at TEXT NOT NULL
		);
	`)
	if err != nil {
		db.Close()
		return nil, err
	}

	return &SQLiteStore{db: db}, nil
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
		job.CreatedAt.UTC().Format("2006-01-02T15:04:05.999999999Z07:00"),
	)

	return err
}

func (s *SQLiteStore) Get(ctx context.Context, id string) (jobs.Job, error) {
	var job jobs.Job
	var payload string
	var createdAt string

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

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}
