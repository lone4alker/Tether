package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/google/uuid"
	"github.com/lone4alker/tether/internal/models"
)

var LeaseLostErr = errors.New("lease lost")
var NotFoundError = errors.New("job Id not found")
var BadRequestError = errors.New("bad request")

type WorkerState string

const (
	Idle       WorkerState = "idle"
	Busy       WorkerState = "busy"
	Terminated WorkerState = "terminated"
)

// defaultPollInterval is how often a worker polls the broker for a job when no
// interval is configured. Kept at 30s for production; the demo overrides it via
// TETHER_WORKER_POLL_INTERVAL so the crash-recovery GIF stays lively.
const defaultPollInterval = 30 * time.Second

// defaultHeartbeatInterval is how often a worker renews the lease on the job it
// is running. It must stay well under the lease duration (30s by default).
const defaultHeartbeatInterval = 10 * time.Second

// defaultLeaseDuration mirrors the broker's default lease, used when a job
// arrives without one, to decide when the worker must give the job up.
const defaultLeaseDuration = 30 * time.Second

// ProcessFunc runs one job. ctx is cancelled when the worker loses the job's
// lease (or shuts down); a handler should stop promptly when it is. Because
// delivery is at-least-once, a handler with side effects should also be
// idempotent on job.Id, e.g. by recording processed IDs.
type ProcessFunc func(ctx context.Context, job models.Job) error

type Worker struct {
	Id             uuid.UUID
	State          WorkerState
	BrokerEndpoint string
	Process        ProcessFunc
	JobType        string
	PollInterval   time.Duration
	// HeartbeatInterval defaults to defaultHeartbeatInterval; tests shorten it.
	HeartbeatInterval time.Duration
	logger            *slog.Logger
}

func NewWorker(brokerEndpoint string, proccesFunc ProcessFunc, jobType string, pollInterval time.Duration) *Worker {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	return &Worker{
		Id:                uuid.New(),
		State:             Idle,
		BrokerEndpoint:    brokerEndpoint,
		Process:           proccesFunc,
		JobType:           jobType,
		PollInterval:      pollInterval,
		HeartbeatInterval: defaultHeartbeatInterval,
		logger:            logger,
	}

}

func (w *Worker) Start(stopCh <-chan struct{}) {
	ticker := time.NewTicker(w.PollInterval)

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			func() {
				// make http GET Request here
				endpoint := fmt.Sprintf("%s/queues/%s/jobs", w.BrokerEndpoint, w.JobType)

				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()

				req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
				client := &http.Client{}
				resp, err := client.Do(req)

				if err != nil {
					// handle error
					w.logger.Error("failed to fetch job from broker", "error", err, "job_type", w.JobType)
					return
				}

				defer resp.Body.Close()

				if resp.StatusCode == http.StatusNotFound {
					w.logger.Debug("no job available", "job_type", w.JobType)
					return
				}

				if resp.StatusCode < 200 || resp.StatusCode >= 300 {
					w.logger.Error("unexpected status fetching job", "status", resp.StatusCode, "job_type", w.JobType)
				}

				var job models.Job

				// Decode the JSON response
				if err := json.NewDecoder(resp.Body).Decode(&job); err != nil {
					w.logger.Error("failed to decode job response", "error", err, "job_type", w.JobType)
					return
				}

				w.logger.Info("job received", "job_id", job.Id, "job_type", w.JobType)

				//else -> Process and Update the broker
				w.ProcessJob(job, stopCh)
			}()
		}
	}
}

func (w *Worker) updateJobRequest(job models.Job) error {
	updateEndpoint := fmt.Sprintf("%s/queues/%s/jobs/%s", w.BrokerEndpoint, w.JobType, job.Id)

	bodyBytes, err := json.Marshal(job)

	if err != nil {
		return fmt.Errorf("error marshalling bodybytes: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	updateBody := bytes.NewBuffer(bodyBytes)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, updateEndpoint, updateBody)

	if err != nil {
		return fmt.Errorf("error making http put request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	res, err := client.Do(req)

	if err != nil {
		return fmt.Errorf("error, request failed: %w", err)
	}

	defer res.Body.Close()

	if res.StatusCode == http.StatusBadRequest {
		return BadRequestError
	}

	if res.StatusCode == http.StatusNotFound {
		return NotFoundError
	}

	if res.StatusCode == http.StatusConflict {
		return LeaseLostErr
	}

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("unexpected status: %s", res.Status)
	}

	if _, err := io.ReadAll(res.Body); err != nil {
		return fmt.Errorf("error %w", err)
	}

	w.logger.Info("job update accepted by broker", "job_id", job.Id, "job_type", w.JobType, "status", res.Status)

	return nil
}

func (w *Worker) sendHeartbeat(job models.Job) error {
	endpoint := fmt.Sprintf("%s/queues/%s/jobs/%s/heartbeat", w.BrokerEndpoint, w.JobType, job.Id)

	bodyBytes, err := json.Marshal(job)

	if err != nil {
		return fmt.Errorf("error marshalling bodybytes: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	postBody := bytes.NewBuffer(bodyBytes)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, postBody)

	if err != nil {
		return fmt.Errorf("error making http post request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	res, err := client.Do(req)

	if err != nil {
		return fmt.Errorf("error, request failed: %w", err)
	}

	defer res.Body.Close()

	if res.StatusCode == http.StatusBadRequest {
		return BadRequestError
	}

	if res.StatusCode == http.StatusNotFound {
		return NotFoundError
	}

	if res.StatusCode == http.StatusConflict {
		return LeaseLostErr
	}

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("unexpected status: %s", res.Status)
	}

	if _, err := io.ReadAll(res.Body); err != nil {
		return fmt.Errorf("error %w", err)
	}

	w.logger.Debug("heartbeat acknowledged", "job_id", job.Id, "job_type", w.JobType)

	return nil
}

func (w *Worker) UpdateFailedJob(job models.Job) error {
	endpoint := fmt.Sprintf("%s/jobs/%s/fail", w.BrokerEndpoint, job.Id)
	bodyBytes, err := json.Marshal(job)

	if err != nil {
		return fmt.Errorf("error marshalling bodybytes: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	postBody := bytes.NewBuffer(bodyBytes)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, postBody)

	if err != nil {
		return fmt.Errorf("error making http post request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	res, err := client.Do(req)

	if err != nil {
		return fmt.Errorf("error, request failed: %w", err)
	}

	defer res.Body.Close()

	if res.StatusCode == http.StatusConflict {
		return LeaseLostErr
	}

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return fmt.Errorf("unexpected status: %s", res.Status)
	}

	if _, err := io.ReadAll(res.Body); err != nil {
		return fmt.Errorf("error %w", err)
	}

	w.logger.Info("job failure reported to broker", "job_id", job.Id, "job_type", w.JobType, "status", res.Status)

	return nil
}

func (w *Worker) ProcessJob(job models.Job, stopCh <-chan struct{}) {
	// ctx is cancelled the moment this worker stops owning the job, so the
	// handler can stop instead of racing the worker the job was handed to.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	resultCh := make(chan error, 1)

	go func() {
		resultCh <- w.Process(ctx, job)
	}()

	interval := w.HeartbeatInterval
	if interval <= 0 {
		interval = defaultHeartbeatInterval
	}
	heartBeat := time.NewTicker(interval)
	defer heartBeat.Stop()

	leaseDuration := job.LeaseDuration
	if leaseDuration <= 0 {
		leaseDuration = defaultLeaseDuration
	}
	// Self-fencing: if no heartbeat has been acknowledged for a whole lease
	// duration, the broker has (or soon will have) reclaimed the job. Give it
	// up even though the broker could not tell us so (e.g. network partition).
	lastAck := time.Now()

	for {
		select {
		case <-heartBeat.C:
			err := w.sendHeartbeat(job)
			if err == nil {
				lastAck = time.Now()
				continue
			}
			if errors.Is(err, LeaseLostErr) {
				w.logger.Warn("lease lost, cancelling job", "job_id", job.Id, "job_type", w.JobType)
				return
			}
			if time.Since(lastAck) >= leaseDuration {
				w.logger.Warn("no heartbeat acknowledged within lease duration, cancelling job",
					"error", err, "job_id", job.Id, "job_type", w.JobType)
				return
			}
			w.logger.Error("heartbeat failed, will retry next tick", "error", err, "job_id", job.Id, "job_type", w.JobType)
		case err := <-resultCh:
			if err != nil {
				failedErr := w.UpdateFailedJob(job)

				if errors.Is(failedErr, LeaseLostErr) {
					w.logger.Warn("failure report rejected: lease no longer held", "job_id", job.Id, "job_type", w.JobType)
				} else if failedErr != nil {
					w.logger.Error("failed to report job failure to broker", "error", failedErr, "job_id", job.Id, "job_type", w.JobType)
				}
				return
			}

			job.Status = models.StatusCompleted
			job.CompletedAt = time.Now()

			updateErr := w.updateJobRequest(job)

			if errors.Is(updateErr, LeaseLostErr) {
				w.logger.Warn("completion rejected: lease no longer held", "job_id", job.Id, "job_type", w.JobType)
			} else if updateErr != nil {
				w.logger.Error("failed to update completed job on broker", "error", updateErr, "job_id", job.Id, "job_type", w.JobType)
			}

			return
		case <-stopCh:
			return
		}
	}
}
