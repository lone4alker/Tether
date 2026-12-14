package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/lone4alker/tether/internal/models"
	"github.com/google/uuid"
)

// newTestJob builds a minimal job for exercising ProcessJob.
func newTestJob() models.Job {
	return models.Job{
		Id:       uuid.New(),
		Name:     "test-job",
		TaskType: "email_job",
		Status:   models.StatusInProgress,
	}
}

// TestProcessJob_Success verifies that when Process returns nil, the worker
// marks the job completed and sends a PUT update to the broker.
func TestProcessJob_Success(t *testing.T) {
	var gotUpdate bool

	// Fake broker: record the PUT update call.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			gotUpdate = true
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	process := func(ctx context.Context, j models.Job) error {
		return nil // pretend the work succeeded
	}

	// pollInterval is unused here (ProcessJob is called directly, not Start);
	// 0 falls back to the default in NewWorker.
	w := NewWorker(srv.URL, process, "email_job", 0)

	stopCh := make(chan struct{})
	w.ProcessJob(newTestJob(), stopCh) // blocks until the job finishes

	if !gotUpdate {
		t.Fatal("expected worker to PUT a job update to the broker")
	}
}

// TestProcessJob_LeaseLost verifies that when a heartbeat comes back 409
// Conflict (lease lost: the job was reclaimed or leased to someone else), the
// worker abandons the job AND cancels the handler's context so it stops work.
func TestProcessJob_LeaseLost(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Heartbeat endpoint returns 409 -> LeaseLostErr.
		w.WriteHeader(http.StatusConflict)
	}))
	defer srv.Close()

	cancelled := make(chan error, 1)
	// Long-running handler that only stops when its context is cancelled.
	process := func(ctx context.Context, j models.Job) error {
		select {
		case <-ctx.Done():
			cancelled <- ctx.Err()
			return ctx.Err()
		case <-time.After(30 * time.Second):
			return nil
		}
	}

	w := NewWorker(srv.URL, process, "email_job", 0)
	w.HeartbeatInterval = 20 * time.Millisecond

	done := make(chan struct{})
	go func() {
		w.ProcessJob(newTestJob(), make(chan struct{}))
		close(done)
	}()

	select {
	case <-done:
		// good: worker returned after losing the lease
	case <-time.After(5 * time.Second):
		t.Fatal("ProcessJob did not abandon job after lease lost")
	}

	select {
	case err := <-cancelled:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler context was not cancelled after lease lost")
	}
}

// TestProcessJob_SelfFencesWhenBrokerUnreachable verifies that a worker that
// cannot get any heartbeat acknowledged for a whole lease duration gives the
// job up on its own: the broker will have reclaimed it, but a partitioned
// worker never hears the 409 that would tell it so.
func TestProcessJob_SelfFencesWhenBrokerUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Every heartbeat fails with a non-lease error (broker unhealthy).
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	cancelled := make(chan struct{}, 1)
	process := func(ctx context.Context, j models.Job) error {
		<-ctx.Done()
		cancelled <- struct{}{}
		return ctx.Err()
	}

	w := NewWorker(srv.URL, process, "email_job", 0)
	w.HeartbeatInterval = 20 * time.Millisecond

	job := newTestJob()
	job.LeaseDuration = 100 * time.Millisecond

	done := make(chan struct{})
	go func() {
		w.ProcessJob(job, make(chan struct{}))
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker kept the job although no heartbeat was acknowledged for a whole lease")
	}
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("handler context was not cancelled when the worker self-fenced")
	}
}

// TestProcessJob_SendsLeaseToken verifies the worker echoes the job's lease
// token on heartbeat and completion, which is what lets the broker fence off
// stale workers.
func TestProcessJob_SendsLeaseToken(t *testing.T) {
	tokens := make(chan int64, 8)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body models.Job
		if err := json.NewDecoder(r.Body).Decode(&body); err == nil {
			tokens <- body.LeaseToken
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()

	process := func(ctx context.Context, j models.Job) error {
		time.Sleep(60 * time.Millisecond) // long enough for a heartbeat
		return nil
	}
	w := NewWorker(srv.URL, process, "email_job", 0)
	w.HeartbeatInterval = 20 * time.Millisecond

	job := newTestJob()
	job.LeaseToken = 12345
	w.ProcessJob(job, make(chan struct{}))

	close(tokens)
	n := 0
	for tok := range tokens {
		n++
		if tok != 12345 {
			t.Errorf("request carried lease_token %d, want 12345", tok)
		}
	}
	if n < 2 {
		t.Fatalf("got %d requests, want at least a heartbeat and a completion", n)
	}
}
