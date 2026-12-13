package flowcore

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	mrand "math/rand/v2"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// Error codes the SDK reports on fail.
const (
	ErrorCodeHandlerError     = "handler_error"
	ErrorCodeHandlerPanic     = "handler_panic"
	ErrorCodeWorkerShutdown   = "worker_shutdown"
	ErrorCodeResultTooLarge   = "result_too_large"
	ErrorCodeInvalidResult    = "invalid_result"
	ErrorCodeUnregisteredType = "unregistered_task_type"

	maxErrorMessageBytes = 1024
	// minServerErrorMessageBytes is the smallest error_message limit a
	// server can be configured with (FLOWCORE_MAX_ERROR_MESSAGE_BYTES).
	minServerErrorMessageBytes = 64
	// maxClaimBatch and maxClaimTaskTypes are the server's upper limits.
	maxClaimBatch       = 256
	maxClaimTaskTypes   = 32
	codeValidationError = "validation_error"
)

// handlerStopWait bounds how long Run waits for cancelled handlers and their
// acknowledgements after a forced drain.
var handlerStopWait = 10 * time.Second

// Task is what a handler receives. The lease token stays inside the SDK.
type Task struct {
	ID          string
	JobID       string
	Type        string
	Payload     json.RawMessage
	Attempt     int
	MaxAttempts int
}

// HandlerFunc runs one attempt of a task. A nil error completes the task with
// the returned result (nil stores no result). A plain error is retryable;
// wrap it with Permanent to fail the task without retries. The context is
// cancelled when the lease is lost or a forced shutdown begins.
type HandlerFunc func(ctx context.Context, t Task) (json.RawMessage, error)

type permanentError struct{ err error }

func (p *permanentError) Error() string { return p.err.Error() }
func (p *permanentError) Unwrap() error { return p.err }

// Permanent marks err as non-retryable. Permanent(nil) is nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p *permanentError
	return errors.As(err, &p)
}

// WorkerConfig configures a Worker. Zero values take the defaults shown.
type WorkerConfig struct {
	BaseURL       string        // required, for example http://127.0.0.1:8080
	Token         string        // required, the shared worker token
	WorkerID      string        // default <hostname>-<pid>-<random>
	Concurrency   int           // tasks run at once; default 1
	DrainTimeout  time.Duration // wait for in-flight tasks on shutdown; default 25s
	PollMin       time.Duration // first wait after an empty claim; default 100ms
	PollMax       time.Duration // longest wait between empty claims; default 2s
	MaxClaimBatch int           // most tasks asked for per claim; default 32
	HTTPClient    *http.Client  // default: 30s timeout
	Logger        *slog.Logger  // default: discard
}

// Worker claims tasks for its registered types and runs them.
type Worker struct {
	cfg      WorkerConfig
	client   *Client
	log      *slog.Logger
	mu       sync.Mutex
	handlers map[string]HandlerFunc
	started  bool
	inFlight atomic.Int64
	freed    chan struct{}
	forced   atomic.Bool
}

// NewWorker validates cfg and returns a Worker.
func NewWorker(cfg WorkerConfig) (*Worker, error) {
	client, err := NewClient(cfg.BaseURL, cfg.Token, cfg.HTTPClient)
	if err != nil {
		return nil, err
	}
	if cfg.WorkerID == "" {
		cfg.WorkerID = defaultWorkerID()
	}
	if len(cfg.WorkerID) > 128 || strings.Contains(cfg.WorkerID, cfg.Token) {
		return nil, errors.New("flowcore: worker ID must be at most 128 bytes and must not contain the token")
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 25 * time.Second
	}
	if cfg.PollMin <= 0 {
		cfg.PollMin = 100 * time.Millisecond
	}
	if cfg.PollMax < cfg.PollMin {
		cfg.PollMax = max(2*time.Second, cfg.PollMin)
	}
	if cfg.MaxClaimBatch <= 0 {
		cfg.MaxClaimBatch = 32
	}
	if cfg.MaxClaimBatch > maxClaimBatch {
		cfg.MaxClaimBatch = maxClaimBatch
	}
	log := cfg.Logger
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	log = log.With("worker_id", cfg.WorkerID)
	return &Worker{cfg: cfg, client: client, log: log, handlers: map[string]HandlerFunc{}, freed: make(chan struct{}, 1)}, nil
}

// ID returns the worker ID sent with claims.
func (w *Worker) ID() string { return w.cfg.WorkerID }

// Handle registers h for taskType. It panics on an empty type, a type with
// leading or trailing spaces (the server trims types, so it would never
// match), a nil handler, a duplicate, or a call after Run has started.
func (w *Worker) Handle(taskType string, h HandlerFunc) {
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case w.started:
		panic("flowcore: Handle called after Run")
	case taskType == "" || h == nil:
		panic("flowcore: Handle needs a task type and a handler")
	case strings.TrimSpace(taskType) != taskType:
		panic("flowcore: task type must not have leading or trailing spaces: " + strconv.Quote(taskType))
	case w.handlers[taskType] != nil:
		panic("flowcore: duplicate handler for " + taskType)
	}
	w.handlers[taskType] = h
}

// Run claims and runs tasks until ctx ends, then stops claiming and waits up
// to DrainTimeout for in-flight tasks, which keep heartbeating. After that it
// cancels the remaining handlers and reports them as retryable
// worker_shutdown failures. Tasks it could not acknowledge are recovered by
// lease expiry. Run returns nil after a graceful stop and an error when it
// cannot start or the server rejects the worker token.
func (w *Worker) Run(ctx context.Context) error {
	w.mu.Lock()
	if w.started {
		w.mu.Unlock()
		return errors.New("flowcore: Run called twice")
	}
	w.started = true
	types := make([]string, 0, len(w.handlers))
	for t := range w.handlers {
		types = append(types, t)
	}
	w.mu.Unlock()
	if len(types) == 0 {
		return errors.New("flowcore: no handlers registered")
	}
	if len(types) > maxClaimTaskTypes {
		return fmt.Errorf("flowcore: at most %d task types per worker (got %d)", maxClaimTaskTypes, len(types))
	}
	sort.Strings(types)

	// Task contexts do not derive from ctx, so a shutdown signal lets
	// handlers finish while heartbeats continue.
	base, cancelAll := context.WithCancel(context.Background())
	defer cancelAll()
	var wg sync.WaitGroup
	runErr := w.claimLoop(ctx, base, types, &wg)

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	if w.inFlight.Load() > 0 {
		w.log.Info("draining in-flight tasks", "in_flight", w.inFlight.Load())
	}
	select {
	case <-done:
	case <-time.After(w.cfg.DrainTimeout):
		w.log.Warn("drain timeout, cancelling handlers", "in_flight", w.inFlight.Load())
		w.forced.Store(true)
		cancelAll()
		select {
		case <-done:
		case <-time.After(handlerStopWait):
			// A handler that ignores its context keeps its goroutine; its
			// lease expires and the sweeper recovers the task.
			w.log.Warn("handlers did not stop after cancellation", "in_flight", w.inFlight.Load())
		}
	}
	w.log.Info("worker stopped")
	return runErr
}

func (w *Worker) claimLoop(ctx, base context.Context, types []string, wg *sync.WaitGroup) error {
	poll := w.cfg.PollMin
	for ctx.Err() == nil {
		free := w.cfg.Concurrency - int(w.inFlight.Load())
		if free <= 0 {
			select {
			case <-ctx.Done():
			case <-w.freed:
			}
			continue
		}
		sent := time.Now()
		resp, err := w.client.Claim(ctx, w.cfg.WorkerID, types, min(free, w.cfg.MaxClaimBatch))
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			// A rejected claim (bad token, invalid worker ID or task types,
			// redirect) will not succeed on retry, so stop and report it.
			if !retryable(err) {
				return err
			}
			w.log.Warn("claim failed", "error", errSummary(err))
		}
		if err != nil || len(resp.Tasks) == 0 {
			sleepCtx(ctx, poll/2+time.Duration(mrand.Int64N(int64(poll/2)+1)))
			poll = min(poll*2, w.cfg.PollMax)
			continue
		}
		poll = w.cfg.PollMin
		lease := time.Duration(resp.LeaseDurationMs) * time.Millisecond
		hb := time.Duration(resp.HeartbeatIntervalMs) * time.Millisecond
		for _, t := range resp.Tasks {
			w.inFlight.Add(1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					w.inFlight.Add(-1)
					select {
					case w.freed <- struct{}{}:
					default:
					}
				}()
				w.runTask(base, t, sent, lease, hb)
			}()
		}
	}
	return nil
}

type ack struct {
	complete  bool
	result    json.RawMessage
	retryable bool
	code      string
	message   string
}

func (w *Worker) runTask(base context.Context, ct ClaimedTask, claimSent time.Time, lease, hbEvery time.Duration) {
	start := time.Now()
	log := w.log.With("task_id", ct.TaskID, "job_id", ct.JobID, "attempt", ct.Attempt)
	taskCtx, cancel := context.WithCancel(base)
	defer cancel()

	// deadline is a local, conservative estimate of lease expiry: measured
	// from when the request that set it was sent.
	var deadline atomic.Int64
	deadline.Store(claimSent.Add(lease).UnixNano())
	var lost atomic.Bool
	stopHB := make(chan struct{})
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		if hbEvery <= 0 {
			return
		}
		timer := time.NewTimer(hbEvery)
		defer timer.Stop()
		for {
			// Heartbeats stop when the task context ends, including the
			// forced cancel at drain timeout, so a handler that ignores its
			// context cannot keep renewing the lease.
			select {
			case <-stopHB:
				return
			case <-taskCtx.Done():
				return
			case <-timer.C:
			}
			sent := time.Now()
			hctx, hcancel := context.WithTimeout(taskCtx, hbEvery)
			_, err := w.client.Heartbeat(hctx, ct.TaskID, ct.LeaseToken)
			hcancel()
			next := hbEvery
			switch {
			case err == nil:
				deadline.Store(sent.Add(lease).UnixNano())
			case IsCode(err, CodeLeaseLost) || IsCode(err, CodeAttemptAlreadyFinished):
				lost.Store(true)
				cancel()
				return
			default:
				if taskCtx.Err() != nil {
					return
				}
				log.Warn("heartbeat failed", "error", errSummary(err))
				// Retry well before the lease runs out instead of waiting a
				// full interval, which can equal half the lease.
				next = max(hbEvery/4, 50*time.Millisecond)
			}
			timer.Reset(next)
		}
	}()

	a := w.execute(taskCtx, ct)
	close(stopHB)
	<-hbDone
	if lost.Load() {
		log.Warn("task finished", "outcome", "lease_lost", "duration_ms", time.Since(start).Milliseconds())
		return
	}
	outcome := w.acknowledge(ct, a, time.Unix(0, deadline.Load()), log)
	log.Info("task finished", "outcome", outcome, "duration_ms", time.Since(start).Milliseconds())
}

// execute runs the handler and turns its outcome into an acknowledgement.
func (w *Worker) execute(ctx context.Context, ct ClaimedTask) (a ack) {
	w.mu.Lock()
	h := w.handlers[ct.TaskType]
	w.mu.Unlock()
	if h == nil {
		return ack{retryable: true, code: ErrorCodeUnregisteredType, message: "no handler registered for this task type"}
	}
	defer func() {
		if r := recover(); r != nil {
			a = ack{retryable: true, code: ErrorCodeHandlerPanic, message: cleanMessage(fmt.Sprint(r))}
		}
	}()
	result, err := h(ctx, Task{ID: ct.TaskID, JobID: ct.JobID, Type: ct.TaskType, Payload: ct.Payload, Attempt: ct.Attempt, MaxAttempts: ct.MaxAttempts})
	switch {
	case err != nil && w.forced.Load():
		return ack{retryable: true, code: ErrorCodeWorkerShutdown, message: cleanMessage(err.Error())}
	case err != nil:
		return ack{retryable: !IsPermanent(err), code: ErrorCodeHandlerError, message: cleanMessage(err.Error())}
	case result != nil && !json.Valid(result):
		return ack{code: ErrorCodeInvalidResult, message: "handler returned invalid JSON"}
	}
	return ack{complete: true, result: result}
}

// acknowledge sends a, retrying network and 5xx errors until the lease
// would have expired. A retried ack that the server already applied comes
// back as a replay.
func (w *Worker) acknowledge(ct ClaimedTask, a ack, deadline time.Time, log *slog.Logger) string {
	send := func(ctx context.Context, a ack) (AckResponse, error) {
		if a.complete {
			return w.client.Complete(ctx, ct.TaskID, ct.LeaseToken, a.result)
		}
		return w.client.Fail(ctx, ct.TaskID, ct.LeaseToken, a.retryable, a.code, a.message)
	}
	wait := 100 * time.Millisecond
	for {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		resp, err := send(ctx, a)
		cancel()
		switch {
		case err == nil:
			if resp.Replayed {
				return resp.Status + "_replayed"
			}
			return resp.Status
		case a.complete && (IsCode(err, CodeResultTooLarge) || IsCode(err, ErrorCodeInvalidResult)):
			code := ErrorCodeResultTooLarge
			if IsCode(err, ErrorCodeInvalidResult) {
				code = ErrorCodeInvalidResult
			}
			a = ack{code: code, message: "server rejected the handler result"}
			continue
		case IsCode(err, CodeLeaseLost) || IsCode(err, CodeAttemptAlreadyFinished):
			return "lease_lost"
		case !a.complete && IsCode(err, codeValidationError) && len(a.message) > minServerErrorMessageBytes:
			// The server may be configured with a shorter error_message limit
			// than ours; every server accepts this many bytes.
			a.message = truncateUTF8(a.message, minServerErrorMessageBytes)
			continue
		case !retryable(err) && !errors.Is(err, context.DeadlineExceeded):
			log.Warn("acknowledgement rejected", "error", errSummary(err))
			return "ack_rejected"
		}
		left := time.Until(deadline)
		if left <= 0 {
			log.Warn("acknowledgement not delivered before lease expiry", "error", errSummary(err))
			return "ack_undelivered"
		}
		time.Sleep(min(wait, left))
		wait = min(wait*2, 2*time.Second)
	}
}

// cleanMessage makes handler text acceptable as error_message: valid UTF-8,
// no control characters, at most 1024 bytes.
func cleanMessage(s string) string {
	s = strings.ToValidUTF8(s, "?")
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	return truncateUTF8(strings.TrimSpace(s), maxErrorMessageBytes)
}

// truncateUTF8 cuts s to at most n bytes without splitting a character.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := n
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return strings.TrimSpace(s[:cut])
}

// errSummary is safe to log: the API code, or the error text for transport
// errors. Neither carries the token.
func errSummary(err error) string {
	var ae *APIError
	if errors.As(err, &ae) {
		if ae.Code != "" {
			return ae.Code
		}
		return fmt.Sprintf("http_%d", ae.StatusCode)
	}
	return err.Error()
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

func defaultWorkerID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "worker"
	}
	if len(host) > 64 {
		host = host[:64]
	}
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b))
}
