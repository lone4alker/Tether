package broker

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lone4alker/tether/internal/metrics"
	"github.com/lone4alker/tether/internal/models"
	"github.com/lone4alker/tether/internal/wal"
	"github.com/google/uuid"
)

func newTestQueue(t *testing.T) *Queue {
	t.Helper()
	w, err := wal.Open(filepath.Join(t.TempDir(), "test.wal"))

	if err != nil {
		t.Fatalf("opening test wal: %v", err)
	}
	// Close before TempDir cleanup: Windows cannot delete an open file.
	t.Cleanup(func() { w.Close() })
	return NewQueue(w, &metrics.Metrics{})
}

func createJob() models.Job {
	return models.Job{
		Id:        uuid.New(),
		Name:      "test Job",
		Status:    models.StatusPending,
		CreatedAt: time.Now(),
	}
}

func TestAddJob(t *testing.T) {
	q := newTestQueue(t)
	j := createJob()

	if err := q.AddJob("email", j); err != nil {
		t.Fatalf("AddJob returned unexpected error: %v", err)
	}

	jobs, _ := q.q["email"]
	got := len(jobs)
	want := 1

	if got != want {
		t.Errorf("got %d, wanted %d", got, want)
	}

	if jobs[0].Id.String() != j.Id.String() {
		t.Errorf("got %q, wanted %q", jobs[0].Id.String(), j.Id.String())
	}

	if jobs[0].Name != j.Name {
		t.Errorf("got %q, wanted %q", jobs[0].Name, j.Name)
	}

	if jobs[0].Status != j.Status {
		t.Errorf("got %v, wanted %v", jobs[0].Status, j.Status)
	}

	if jobs[0].CreatedAt != j.CreatedAt {
		t.Errorf("got %v, wanted %v", jobs[0].CreatedAt, j.CreatedAt)
	}
}

func TestRequestJob(t *testing.T) {
	q := newTestQueue(t)
	j := createJob()
	if err := q.AddJob("email", j); err != nil {
		t.Fatalf("AddJob returned unexpected error: %v", err)
	}

	res, err := q.RequestJob("email")

	if res.Status != models.StatusInProgress {
		t.Errorf("got %v, wanted %v", res.Status, models.StatusInProgress)
	}

	if res.StartedAt.IsZero() {
		t.Errorf("got %v, wanted %v", res.StartedAt, time.Now())
	}

	if res.LeaseExpiresAt != res.StartedAt.Add(res.LeaseDuration) {
		t.Errorf("got %v, wanted %v", res.LeaseExpiresAt, res.StartedAt.Add(res.LeaseDuration))
	}

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestRequestJobEmptyQueue(t *testing.T) {
	q := newTestQueue(t)
	expectedErrMsg := ErrNoJobAvailable.Error()

	_, err := q.RequestJob("email")

	if err.Error() != expectedErrMsg {
		t.Errorf("got %v, wanted %v", err.Error(), expectedErrMsg)
	}
}

func TestUpdateJob(t *testing.T) {
	q := newTestQueue(t)
	j := createJob()
	j.Id = uuid.New()
	if err := q.AddJob("email", j); err != nil {
		t.Fatalf("AddJob returned unexpected error: %v", err)
	}

	res, _ := q.RequestJob("email")
	res.Status = models.StatusCompleted
	res.CompletedAt = time.Now()
	res.RetryCount = 1

	job, err := q.UpdateJob("email", res)

	if job.Id != res.Id {
		t.Errorf("got %v, wanted %v", job.Id, res.Id)
	}

	if job.Status != res.Status {
		t.Errorf("got %v, wanted %v", job.Status, res.Status)
	}

	if job.CompletedAt != res.CompletedAt {
		t.Errorf("got %v, wanted %v", job.CompletedAt, res.CompletedAt)
	}

	if job.RetryCount != res.RetryCount {
		t.Errorf("got %v, wanted %v", job.RetryCount, res.RetryCount)
	}

	if job.Name != j.Name {
		t.Errorf("Name was overwritten: got %v, wanted %v", job.Name, j.Name)
	}

	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}

}

func TestCheckForExpiredLeases(t *testing.T) {

	type expectedOutcomes struct {
		jobStatus      models.JobStatus
		retryCount     int
		leaseExpiresAt time.Time
		startedAt      time.Time
		inDLQ          bool
	}

	type jobInputs struct {
		jobStatus              models.JobStatus
		leaseExpiresAt         time.Time
		retryCount, maxRetries int
	}

	expiredLease := time.Now().Add(-1 * time.Hour)
	futureLease := time.Now().Add(1 * time.Hour)

	tests := []struct {
		name     string
		input    jobInputs
		expected expectedOutcomes
	}{
		{"StatusInProgress_and_lease expired",
			jobInputs{jobStatus: models.StatusInProgress, leaseExpiresAt: expiredLease, retryCount: 3, maxRetries: 3},
			expectedOutcomes{jobStatus: models.StatusFailed, retryCount: 3, leaseExpiresAt: expiredLease, inDLQ: true}},

		{"RetryCount_<_MaxRetries", jobInputs{jobStatus: models.StatusInProgress, leaseExpiresAt: expiredLease, retryCount: 0, maxRetries: 4},
			expectedOutcomes{jobStatus: models.StatusPending, retryCount: 1, leaseExpiresAt: time.Time{}, startedAt: time.Time{}}},

		{"Job_is_StatusInProgress_+_lease_not_expired", jobInputs{jobStatus: models.StatusInProgress, leaseExpiresAt: futureLease},
			expectedOutcomes{jobStatus: models.StatusInProgress, leaseExpiresAt: futureLease}},

		{"Job_is_StatusPending_+_lease_expired", jobInputs{jobStatus: models.StatusPending}, expectedOutcomes{jobStatus: models.StatusPending}},

		{"Job_is_StatusCompleted_+_lease_expired", jobInputs{jobStatus: models.StatusCompleted, leaseExpiresAt: expiredLease},
			expectedOutcomes{jobStatus: models.StatusCompleted, leaseExpiresAt: expiredLease}},
	}

	for _, tt := range tests {
		q := newTestQueue(t)
		j := createJob()
		j.Id = uuid.New()
		j.Status = tt.input.jobStatus
		j.LeaseExpiresAt = tt.input.leaseExpiresAt
		j.RetryCount = tt.input.retryCount
		j.MaxRetries = tt.input.maxRetries

		t.Run(tt.name, func(t *testing.T) {
			if err := q.AddJob("email", j); err != nil {
				t.Fatalf("AddJob returned unexpected error: %v", err)
			}

			q.CheckForExpiredLeases()

			var res models.Job
			if tt.expected.inDLQ {
				dlq, _ := q.ListDeadLetter("email")
				for _, dj := range dlq {
					if dj.Id == j.Id {
						res = dj
						break
					}
				}
			} else {
				res, _ = q.ReadJobById("email", j.Id)
			}

			if res.Status != tt.expected.jobStatus {
				t.Errorf("got %v, wanted %v", res.Status, tt.expected.jobStatus)
			}

			if res.RetryCount != tt.expected.retryCount {
				t.Errorf("got %v, wanted %v", res.RetryCount, tt.expected.retryCount)
			}

			if res.LeaseExpiresAt != tt.expected.leaseExpiresAt {
				t.Errorf("got %v, wanted %v", res.LeaseExpiresAt, tt.expected.leaseExpiresAt)
			}

			if res.StartedAt != tt.expected.startedAt {
				t.Errorf("got %v, wanted %v", res.StartedAt, tt.expected.startedAt)
			}

		})
	}
}

func TestLeaseRenewal(t *testing.T) {
	const queueName = "email"

	tests := []struct {
		name        string
		setup       func(t *testing.T) (*Queue, uuid.UUID, int64)
		wantErr     bool
		errContains string
	}{
		{
			name: "renews an in-progress job",
			setup: func(t *testing.T) (*Queue, uuid.UUID, int64) {
				q := newTestQueue(t)
				j := createJob()
				j.Id = uuid.New()
				j.Status = models.StatusInProgress
				j.LeaseDuration = 30 * time.Second
				j.LeaseExpiresAt = time.Now().Add(-time.Hour)
				j.LeaseToken = 42
				if err := q.AddJob(queueName, j); err != nil {
					t.Fatalf("AddJob returned unexpected error: %v", err)
				}
				return q, j.Id, 42
			},
		},
		{
			name: "stale lease token is rejected",
			setup: func(t *testing.T) (*Queue, uuid.UUID, int64) {
				q := newTestQueue(t)
				j := createJob()
				j.Status = models.StatusInProgress
				j.LeaseDuration = 30 * time.Second
				j.LeaseToken = 42
				if err := q.AddJob(queueName, j); err != nil {
					t.Fatalf("AddJob returned unexpected error: %v", err)
				}
				return q, j.Id, 41
			},
			wantErr:     true,
			errContains: "lease token",
		},
		{
			name: "missing lease token is rejected",
			setup: func(t *testing.T) (*Queue, uuid.UUID, int64) {
				q := newTestQueue(t)
				j := createJob()
				j.Status = models.StatusInProgress
				j.LeaseDuration = 30 * time.Second
				if err := q.AddJob(queueName, j); err != nil {
					t.Fatalf("AddJob returned unexpected error: %v", err)
				}
				return q, j.Id, 0
			},
			wantErr:     true,
			errContains: "lease token",
		},
		{
			name: "unknown job id",
			setup: func(t *testing.T) (*Queue, uuid.UUID, int64) {
				q := newTestQueue(t)
				j := createJob()
				j.Id = uuid.New()
				if err := q.AddJob(queueName, j); err != nil {
					t.Fatalf("AddJob returned unexpected error: %v", err)
				}
				return q, uuid.New(), 1
			},
			wantErr:     true,
			errContains: "not found",
		},
		{
			name: "job not in progress",
			setup: func(t *testing.T) (*Queue, uuid.UUID, int64) {
				q := newTestQueue(t)
				j := createJob()
				j.Id = uuid.New()
				j.Status = models.StatusFailed
				if err := q.AddJob(queueName, j); err != nil {
					t.Fatalf("AddJob returned unexpected error: %v", err)
				}
				return q, j.Id, 1
			},
			wantErr:     true,
			errContains: "not in progress",
		},
		{
			name: "renews target in a multi-job queue",
			setup: func(t *testing.T) (*Queue, uuid.UUID, int64) {
				q := newTestQueue(t)

				for i := 0; i < 2; i++ {
					other := createJob()
					other.Id = uuid.New()
					if err := q.AddJob(queueName, other); err != nil {
						t.Fatalf("AddJob returned unexpected error: %v", err)
					}

				}

				target := createJob()
				target.Id = uuid.New()
				target.Status = models.StatusInProgress
				target.LeaseDuration = 30 * time.Second
				target.LeaseExpiresAt = time.Now().Add(-time.Hour)
				target.LeaseToken = 7
				if err := q.AddJob(queueName, target); err != nil {
					t.Fatalf("AddJob returned unexpected error: %v", err)
				}

				return q, target.Id, 7
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q, id, token := tt.setup(t)

			before := time.Now()

			_, err := q.LeaseRenewal(queueName, id, token)

			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got nil")
				}
				if tt.errContains != "" && !strings.Contains(err.Error(), tt.errContains) {
					t.Fatalf("error %q does not contain %q", err.Error(), tt.errContains)
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			res, err := q.ReadJobById(queueName, id)
			if err != nil {
				t.Fatalf("could not re-read job: %v", err)
			}
			if !res.LeaseExpiresAt.After(before) {
				t.Errorf("lease not renewed: expiry %v is not after %v", res.LeaseExpiresAt, before)
			}
		})
	}
}

func TestRecover(t *testing.T) {
	walPath := filepath.Join(t.TempDir(), "recover.wal")

	// First "process": open a WAL, add jobs, then close it.
	w1, err := wal.Open(walPath)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	q1 := NewQueue(w1, &metrics.Metrics{})

	j := createJob()
	j.Id = uuid.New()
	if err := q1.AddJob("email", j); err != nil {
		t.Fatalf("add job: %v", err)
	}
	w1.Close() // simulate the process dying

	// Second "process": fresh queue, same WAL path, recover.
	w2, err := wal.Open(walPath)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer w2.Close()
	q2 := NewQueue(w2, &metrics.Metrics{})
	if err := q2.Recover(); err != nil {
		t.Fatalf("recover: %v", err)
	}

	// The job written before the "crash" should be back.
	got, err := q2.ReadJobById("email", j.Id)
	if err != nil {
		t.Fatalf("job not recovered: %v", err)
	}
	if got.Id != j.Id {
		t.Errorf("got id %v, want %v", got.Id, j.Id)
	}
	if got.Status != models.StatusPending {
		t.Errorf("recovered job status = %v, want pending", got.Status)
	}
}

// makeRunnable clears a job's backoff so the next RequestJob can lease it
// again immediately, instead of waiting out next_run_at.
func makeRunnable(q *Queue, queueName string, id uuid.UUID) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i := range q.q[queueName] {
		if q.q[queueName][i].Id == id {
			q.q[queueName][i].NextRunAt = time.Time{}
		}
	}
}

// TestStaleLeaseIsFenced walks the double-execution scenario: worker A leases
// a job, its lease expires, the job is reclaimed and leased to worker B. A's
// token must now be rejected everywhere, and B's must still work.
func TestStaleLeaseIsFenced(t *testing.T) {
	const queueName = "email"
	q := newTestQueue(t)
	j := createJob()
	j.MaxRetries = 3
	if err := q.AddJob(queueName, j); err != nil {
		t.Fatalf("AddJob: %v", err)
	}

	a, err := q.RequestJob(queueName)
	if err != nil {
		t.Fatalf("lease A: %v", err)
	}
	if a.LeaseToken == 0 {
		t.Fatal("RequestJob issued a zero lease token")
	}

	// A goes silent: expire its lease and let the checker reclaim the job.
	q.mu.Lock()
	q.q[queueName][0].LeaseExpiresAt = time.Now().Add(-time.Second)
	q.mu.Unlock()
	q.CheckForExpiredLeases()

	// While the job is back to pending, A's heartbeat must fail.
	if _, err := q.LeaseRenewal(queueName, j.Id, a.LeaseToken); err == nil {
		t.Fatal("A renewed a lease that had been reclaimed")
	}

	makeRunnable(q, queueName, j.Id)
	b, err := q.RequestJob(queueName)
	if err != nil {
		t.Fatalf("lease B: %v", err)
	}
	if b.LeaseToken == a.LeaseToken {
		t.Fatalf("B got the same lease token as A (%d)", b.LeaseToken)
	}

	// A wakes up: heartbeat, completion and failure must all be fenced off.
	if _, err := q.LeaseRenewal(queueName, j.Id, a.LeaseToken); !errors.Is(err, ErrLeaseMismatch) {
		t.Errorf("stale heartbeat: got %v, want %v", err, ErrLeaseMismatch)
	}
	staleDone := a
	staleDone.Status = models.StatusCompleted
	if _, err := q.UpdateJob(queueName, staleDone); !errors.Is(err, ErrLeaseMismatch) {
		t.Errorf("stale completion: got %v, want %v", err, ErrLeaseMismatch)
	}
	if _, err := q.FailOrRetry(j.Id, a.LeaseToken); !errors.Is(err, ErrLeaseMismatch) {
		t.Errorf("stale failure: got %v, want %v", err, ErrLeaseMismatch)
	}

	// The rejected calls must not have touched B's lease.
	got, err := q.ReadJobById(queueName, j.Id)
	if err != nil {
		t.Fatalf("job vanished after stale calls: %v", err)
	}
	if got.Status != models.StatusInProgress || got.LeaseToken != b.LeaseToken {
		t.Fatalf("B's lease disturbed: status=%v token=%d, want in_progress/%d", got.Status, got.LeaseToken, b.LeaseToken)
	}

	// B, the current holder, can still heartbeat and complete.
	if _, err := q.LeaseRenewal(queueName, j.Id, b.LeaseToken); err != nil {
		t.Fatalf("B heartbeat: %v", err)
	}
	done := b
	done.Status = models.StatusCompleted
	if _, err := q.UpdateJob(queueName, done); err != nil {
		t.Fatalf("B completion: %v", err)
	}
}

// TestRecoverRedriveResetsRetries is the regression test for replaying a
// redrive: after a restart the job must come back exactly as RedriveJob left
// it (pending, zero retries, no backoff), not with its retries used up.
func TestRecoverRedriveResetsRetries(t *testing.T) {
	const queueName = "email"
	walPath := filepath.Join(t.TempDir(), "redrive.wal")

	w1, err := wal.Open(walPath)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	q1 := NewQueue(w1, &metrics.Metrics{})

	j := createJob()
	j.MaxRetries = 1
	if err := q1.AddJob(queueName, j); err != nil {
		t.Fatalf("AddJob: %v", err)
	}

	// Attempt 1 fails -> retry (retry_count 1). Attempt 2 fails -> DLQ.
	for attempt := 1; attempt <= 2; attempt++ {
		makeRunnable(q1, queueName, j.Id)
		leased, err := q1.RequestJob(queueName)
		if err != nil {
			t.Fatalf("attempt %d lease: %v", attempt, err)
		}
		if _, err := q1.FailOrRetry(j.Id, leased.LeaseToken); err != nil {
			t.Fatalf("attempt %d fail: %v", attempt, err)
		}
	}
	if dlq, _ := q1.ListDeadLetter(queueName); len(dlq) != 1 {
		t.Fatalf("expected job in DLQ, got %d", len(dlq))
	}

	if _, err := q1.RedriveJob(queueName, j.Id); err != nil {
		t.Fatalf("redrive: %v", err)
	}
	w1.Close() // crash

	w2, err := wal.Open(walPath)
	if err != nil {
		t.Fatalf("reopen wal: %v", err)
	}
	defer w2.Close()
	q2 := NewQueue(w2, &metrics.Metrics{})
	if err := q2.Recover(); err != nil {
		t.Fatalf("recover: %v", err)
	}

	got, err := q2.ReadJobById(queueName, j.Id)
	if err != nil {
		t.Fatalf("redriven job not in queue after recovery: %v", err)
	}
	if got.Status != models.StatusPending {
		t.Errorf("status = %v, want pending", got.Status)
	}
	if got.RetryCount != 0 {
		t.Errorf("retry_count = %d, want 0 (redrive resets the retry budget)", got.RetryCount)
	}
	if !got.NextRunAt.IsZero() {
		t.Errorf("next_run_at = %v, want zero (no backoff after redrive)", got.NextRunAt)
	}
	if dlq, _ := q2.ListDeadLetter(queueName); len(dlq) != 0 {
		t.Errorf("DLQ has %d jobs after recovery, want 0", len(dlq))
	}
}
