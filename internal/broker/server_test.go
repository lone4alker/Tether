package broker

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/lone4alker/tether/internal/models"
)

// TestHandlersFenceStaleLease drives the HTTP handlers through the stale-worker
// scenario and checks the status codes a worker sees: the old lease holder gets
// 409 Conflict on heartbeat, completion and failure; the current holder gets 200.
func TestHandlersFenceStaleLease(t *testing.T) {
	const queueName = "email"
	bs, err := NewBrokerServer(filepath.Join(t.TempDir(), "server.wal"))
	if err != nil {
		t.Fatalf("NewBrokerServer: %v", err)
	}
	t.Cleanup(func() { bs.Close() })

	call := func(handler http.HandlerFunc, method, path string, body any, pathValues map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatalf("encode body: %v", err)
			}
		}
		req := httptest.NewRequest(method, path, &buf)
		for k, v := range pathValues {
			req.SetPathValue(k, v)
		}
		rec := httptest.NewRecorder()
		handler(rec, req)
		return rec
	}
	lease := func() models.Job {
		t.Helper()
		rec := call(bs.RequestJob, http.MethodGet, "/queues/email/jobs", nil, map[string]string{"queueName": queueName})
		if rec.Code != http.StatusOK {
			t.Fatalf("lease: status %d: %s", rec.Code, rec.Body.String())
		}
		var j models.Job
		if err := json.NewDecoder(rec.Body).Decode(&j); err != nil {
			t.Fatalf("decode leased job: %v", err)
		}
		return j
	}

	rec := call(bs.AddJob, http.MethodPost, "/queues/email/jobs",
		models.Job{Name: "welcome", TaskType: queueName, MaxRetries: 3},
		map[string]string{"queueName": queueName})
	if rec.Code != http.StatusCreated {
		t.Fatalf("submit: status %d: %s", rec.Code, rec.Body.String())
	}

	a := lease()

	// Worker A's lease expires; the checker reclaims the job and B leases it.
	bs.queue.mu.Lock()
	bs.queue.q[queueName][0].LeaseExpiresAt = time.Now().Add(-time.Second)
	bs.queue.mu.Unlock()
	bs.StartLeaseChecker()
	makeRunnable(bs.queue, queueName, a.Id)
	b := lease()

	ids := map[string]string{"queueName": queueName, "jobId": a.Id.String()}

	if rec := call(bs.LeaseRenewal, http.MethodPost, "/heartbeat", a, ids); rec.Code != http.StatusConflict {
		t.Errorf("stale heartbeat: status %d, want 409", rec.Code)
	}
	staleDone := a
	staleDone.Status = models.StatusCompleted
	if rec := call(bs.UpdateJob, http.MethodPut, "/complete", staleDone, ids); rec.Code != http.StatusConflict {
		t.Errorf("stale completion: status %d, want 409", rec.Code)
	}
	if rec := call(bs.FailOrRetryHandler, http.MethodPost, "/fail", a, ids); rec.Code != http.StatusConflict {
		t.Errorf("stale failure: status %d, want 409", rec.Code)
	}

	if rec := call(bs.LeaseRenewal, http.MethodPost, "/heartbeat", b, ids); rec.Code != http.StatusOK {
		t.Errorf("current heartbeat: status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	done := b
	done.Status = models.StatusCompleted
	if rec := call(bs.UpdateJob, http.MethodPut, "/complete", done, ids); rec.Code != http.StatusOK {
		t.Errorf("current completion: status %d, want 200: %s", rec.Code, rec.Body.String())
	}
}
