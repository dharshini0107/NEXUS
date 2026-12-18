package storage

import (
	"context"
	"fmt"

	"github.com/dharshini0107/nexus/internal/jobs"
)

// JobListStore provides bounded access to recently created jobs.
type JobListStore interface {
	ListJobs(ctx context.Context, limit int) ([]jobs.Job, error)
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
