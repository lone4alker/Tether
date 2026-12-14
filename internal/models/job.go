package models

import (
	"time"

	"github.com/google/uuid"
)

type JobStatus string

const (
	StatusPending    JobStatus = "pending"
	StatusInProgress JobStatus = "in_progress"
	StatusCompleted  JobStatus = "completed"
	StatusFailed     JobStatus = "failed"
)

type Job struct {
	Id             uuid.UUID      `json:"id"`
	Name           string         `json:"name"`
	TaskType       string         `json:"task_type"`
	Payload        map[string]any `json:"payload"`
	Status         JobStatus      `json:"status"`
	CreatedAt      time.Time      `json:"created_at"`
	StartedAt      time.Time      `json:"started_at"`
	CompletedAt    time.Time      `json:"completed_at"`
	LeaseDuration  time.Duration  `json:"lease_duration"`
	LeaseExpiresAt time.Time      `json:"lease_expires_at"`
	// LeaseToken is a fencing token: a fresh value is issued every time the
	// job is leased, and heartbeat/complete/fail must echo it back. A worker
	// whose lease expired holds an old token, so the broker rejects its calls
	// once the job has been reclaimed or re-leased to someone else.
	LeaseToken int64     `json:"lease_token"`
	MaxRetries int       `json:"max_retries"`
	RetryCount int       `json:"retry_count"`
	NextRunAt  time.Time `json:"next_run_at"`
}
