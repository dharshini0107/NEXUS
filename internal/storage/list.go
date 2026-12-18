package storage

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/dharshini0107/nexus/internal/jobs"
)

// JobListStore provides bounded access to recently created jobs.
type JobListStore interface {
	ListJobs(ctx context.Context, limit int) ([]jobs.Job, error)
}

func listJobs(ctx context.Context, db *sql.DB, query string, limit int) ([]jobs.Job, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("limit must be between 1 and 100")
	}

	rows, err := db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("query job IDs: %w", err)
	}

	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, fmt.Errorf("scan job ID: %w", err)
		}
		ids = append(ids, id)
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate job IDs: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close job rows: %w", err)
	}

	result := make([]jobs.Job, 0, len(ids))
	for _, id := range ids {
		var job jobs.Job
		if err := db.QueryRowContext(ctx, `SELECT id FROM jobs WHERE id = ?`, id).Scan(&job.ID); err != nil {
			return nil, fmt.Errorf("read job ID %s: %w", id, err)
		}
		result = append(result, job)
	}

	return result, nil
}

func (s *SQLiteStore) ListJobs(ctx context.Context, limit int) ([]jobs.Job, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("limit must be between 1 and 100")
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT id FROM jobs ORDER BY created_at DESC, id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("list SQLite job IDs: %w", err)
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
			return nil, fmt.Errorf("read SQLite job %s: %w", id, err)
		}
		result = append(result, job)
	}
	return result, nil
}

func (s *PostgresStore) ListJobs(ctx context.Context, limit int) ([]jobs.Job, error) {
	if limit < 1 || limit > 100 {
		return nil, fmt.Errorf("limit must be between 1 and 100")
	}

	rows, err := s.db.QueryContext(ctx,
		`SELECT id FROM jobs ORDER BY created_at DESC, id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list PostgreSQL job IDs: %w", err)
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
			return nil, fmt.Errorf("read PostgreSQL job %s: %w", id, err)
		}
		result = append(result, job)
	}
	return result, nil
}
