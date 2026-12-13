// Package flowcore is the Go worker SDK for FlowCore (PHASE_04 §8).
//
// Execution is at-least-once: a handler can run more than once for the same
// task (a crash after a side effect, a lost acknowledgement, an expired lease).
// Handlers must make their effects idempotent, for example by keying them on
// Task.ID.
package flowcore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Error codes the server returns that the SDK acts on.
const (
	CodeLeaseLost              = "lease_lost"
	CodeAttemptAlreadyFinished = "attempt_already_finished"
	CodeResultTooLarge         = "result_too_large"
	CodeUnauthorized           = "unauthorized"
)

// APIError is a non-2xx response from the FlowCore API.
type APIError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *APIError) Error() string {
	if e.Code == "" {
		return fmt.Sprintf("flowcore: HTTP %d", e.StatusCode)
	}
	return fmt.Sprintf("flowcore: HTTP %d %s: %s", e.StatusCode, e.Code, e.Message)
}

// IsCode reports whether err is an *APIError with the given code.
func IsCode(err error, code string) bool {
	var ae *APIError
	return errors.As(err, &ae) && ae.Code == code
}

// retryable reports whether a request that failed with err may be sent again:
// network errors and 5xx/429 responses. Context cancellation is not retryable.
func retryable(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ae *APIError
	if errors.As(err, &ae) {
		return ae.StatusCode >= 500 || ae.StatusCode == http.StatusTooManyRequests
	}
	return true
}

// Client calls the worker endpoints. It holds the shared worker token and
// never logs it.
type Client struct {
	base  string
	token string
	http  *http.Client
}

// NewClient returns a client for baseURL (for example http://127.0.0.1:8080).
// A nil httpClient uses one with a 30 second timeout.
func NewClient(baseURL, token string, httpClient *http.Client) (*Client, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("flowcore: base URL must be http(s)://host[:port][/path] with no user info, query or fragment")
	}
	if token == "" {
		return nil, errors.New("flowcore: worker token is required")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	// The worker API never redirects. Refusing redirects keeps the bearer
	// token from following one to another host or to plain HTTP.
	hc := *httpClient
	hc.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &Client{base: u.String(), token: token, http: &hc}, nil
}

// ClaimedTask is a leased task as the claim endpoint returns it.
type ClaimedTask struct {
	TaskID         string          `json:"task_id"`
	JobID          string          `json:"job_id"`
	TaskType       string          `json:"task_type"`
	Payload        json.RawMessage `json:"payload"`
	Attempt        int             `json:"attempt"`
	MaxAttempts    int             `json:"max_attempts"`
	LeaseToken     string          `json:"lease_token"`
	LeaseExpiresAt time.Time       `json:"lease_expires_at"`
}

// ClaimResponse is the body of POST /v1/workers/claim.
type ClaimResponse struct {
	LeaseDurationMs     int64         `json:"lease_duration_ms"`
	HeartbeatIntervalMs int64         `json:"heartbeat_interval_ms"`
	Tasks               []ClaimedTask `json:"tasks"`
}

// AckResponse is the body of a complete or fail call.
type AckResponse struct {
	Status    string     `json:"status"`
	Attempt   int        `json:"attempt"`
	NextRunAt *time.Time `json:"next_run_at"`
	Replayed  bool       `json:"replayed"`
}

// Claim leases up to maxTasks tasks of the given types.
func (c *Client) Claim(ctx context.Context, workerID string, taskTypes []string, maxTasks int) (ClaimResponse, error) {
	var out ClaimResponse
	err := c.doLimit(ctx, http.MethodPost, "/v1/workers/claim", map[string]any{
		"worker_id": workerID, "task_types": taskTypes, "max_tasks": maxTasks,
	}, &out, claimResponseLimit(maxTasks))
	return out, err
}

// Heartbeat extends a lease and returns the new expiry.
func (c *Client) Heartbeat(ctx context.Context, taskID, leaseToken string) (time.Time, error) {
	var out struct {
		LeaseExpiresAt time.Time `json:"lease_expires_at"`
	}
	err := c.do(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(taskID)+"/heartbeat", map[string]any{"lease_token": leaseToken}, &out)
	return out.LeaseExpiresAt, err
}

// Complete marks the task succeeded. A nil result stores no result.
func (c *Client) Complete(ctx context.Context, taskID, leaseToken string, result json.RawMessage) (AckResponse, error) {
	body := map[string]any{"lease_token": leaseToken}
	if result != nil {
		body["result"] = result
	}
	var out AckResponse
	err := c.do(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(taskID)+"/complete", body, &out)
	return out, err
}

// Fail reports a failed attempt. retryable=false fails the task permanently.
func (c *Client) Fail(ctx context.Context, taskID, leaseToken string, retryable bool, errorCode, errorMessage string) (AckResponse, error) {
	body := map[string]any{"lease_token": leaseToken, "retryable": retryable, "error_code": errorCode}
	if errorMessage != "" {
		body["error_message"] = errorMessage
	}
	var out AckResponse
	err := c.do(ctx, http.MethodPost, "/v1/tasks/"+url.PathEscape(taskID)+"/fail", body, &out)
	return out, err
}

// Response size limits. A task payload is at most 64 KiB of JSON text, and
// JSON escaping can grow it up to six times, so a claim allows that much per
// task plus room for the envelope.
const (
	maxResponseBytes        = 1 << 20
	maxClaimedTaskJSONBytes = 6*(64<<10) + 4<<10
)

func claimResponseLimit(maxTasks int) int64 {
	return maxResponseBytes + int64(max(maxTasks, 0))*maxClaimedTaskJSONBytes
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	return c.doLimit(ctx, method, path, body, out, maxResponseBytes)
}

func (c *Client) doLimit(ctx context.Context, method, path string, body, out any, limit int64) error {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, r)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > limit {
		return fmt.Errorf("flowcore: %s response exceeds %d bytes", path, limit)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		ae := &APIError{StatusCode: resp.StatusCode}
		var env struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
			} `json:"error"`
		}
		if json.Unmarshal(data, &env) == nil {
			ae.Code, ae.Message = env.Error.Code, env.Error.Message
		}
		return ae
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("flowcore: decode %s response: %w", path, err)
	}
	return nil
}
