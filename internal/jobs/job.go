package jobs

import (
	"encoding/json"
	"time"
)

type Job struct {
	ID           string          `json:"id"`
	Type         string          `json:"type"`
	Payload      json.RawMessage `json:"payload"`
	Status       string          `json:"status"`
	Result       json.RawMessage `json:"result,omitempty"`
	Error        string          `json:"error,omitempty"`
	CreatedAt    time.Time       `json:"created_at"`
	TerminalAt   time.Time       `json:"terminal_at,omitempty"`
	WorkerID     string          `json:"worker_id,omitempty"`
	LeaseUntil   int64           `json:"lease_until,omitempty"`
	FencingToken int64           `json:"fencing_token"`
	Attempt      int             `json:"attempt"`
	MaxAttempts  int             `json:"max_attempts"`
	ScheduledAt  time.Time       `json:"scheduled_at"`
}
