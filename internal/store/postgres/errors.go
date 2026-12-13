package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"

	"github.com/bos-code/flowcore/internal/domain"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/puddle/v2"
)

// Readiness and store failure reason constants matching the HTTP readiness contract.
const (
	ReasonDatabaseUnavailable = "database_unavailable"
	ReasonDatabaseTimeout     = "database_timeout"
	ReasonSchemaMissing       = "schema_missing"
	ReasonSchemaIncompatible  = "schema_incompatible"
	ReasonPermissionDenied    = "database_permission_denied"
	ReasonShuttingDown        = "shutting_down"
)

// Sentinel errors corresponding to each classified failure reason.
var (
	ErrDatabaseUnavailable = errors.New(ReasonDatabaseUnavailable)
	ErrDatabaseTimeout     = errors.New(ReasonDatabaseTimeout)
	ErrSchemaMissing       = errors.New(ReasonSchemaMissing)
	ErrSchemaIncompatible  = errors.New(ReasonSchemaIncompatible)
	ErrPermissionDenied    = errors.New(ReasonPermissionDenied)
	ErrShuttingDown        = errors.New(ReasonShuttingDown)
)

// Application-level store sentinel errors that do not represent database or
// readiness failures.
var (
	ErrIdempotencyConflict = errors.New("idempotency_conflict")
	ErrJobNotFound         = errors.New("job_not_found")
)

// Error is a sanitized PostgreSQL store error that exposes structured failure
// classification and SQLSTATE codes without leaking DSN credentials, userinfo,
// passwords, or query tokens.
type Error struct {
	Op        string
	Reason    string
	Code      string
	Retryable bool
	cause     error
}

// NewError constructs a sanitized *Error with an explicit reason and optional
// SQLSTATE code. Any driver error wrapping raw connection strings or config is
// stripped before storage.
func NewError(op, reason, code string, retryable bool, cause error) *Error {
	return &Error{
		Op:        op,
		Reason:    reason,
		Code:      code,
		Retryable: retryable,
		cause:     sanitizeCause(reason, cause),
	}
}

// Error formats a credential-free diagnostic summary.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	reason := e.Reason
	if reason == "" {
		reason = "database_error"
	}
	var b strings.Builder
	b.WriteString("postgres")
	if e.Op != "" {
		b.WriteByte(' ')
		b.WriteString(e.Op)
	}
	b.WriteString(": ")
	b.WriteString(reason)
	if e.Code != "" {
		b.WriteString(" (sqlstate=")
		b.WriteString(e.Code)
		b.WriteByte(')')
	}
	return b.String()
}

// Unwrap returns the sanitized underlying cause, if any.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// Is matches sentinel errors corresponding to the classified failure reason.
func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}
	if sentinel := sentinelForReason(e.Reason); sentinel != nil && target == sentinel {
		return true
	}
	return false
}

// SQLState returns the PostgreSQL SQLSTATE code if the error originated from a
// PostgreSQL server error, or an empty string otherwise.
func (e *Error) SQLState() string {
	if e == nil {
		return ""
	}
	return e.Code
}

// ClassifyError maps a PostgreSQL, pool, context, or transport error into a
// sanitized *Error using SQLSTATE codes and typed error inspection. It returns
// nil if err is nil.
func ClassifyError(op string, err error) error {
	if err == nil {
		return nil
	}

	var existing *Error
	if errors.As(err, &existing) {
		if op == "" || existing.Op == op {
			return existing
		}
		return &Error{
			Op:        op,
			Reason:    existing.Reason,
			Code:      existing.Code,
			Retryable: existing.Retryable,
			cause:     existing.cause,
		}
	}

	err = stripSensitiveDriverWrappers(err)

	if errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrJobNotFound) || errors.Is(err, domain.ErrValidation) {
		return err
	}

	if errors.Is(err, ErrShuttingDown) || errors.Is(err, puddle.ErrClosedPool) {
		return &Error{
			Op:        op,
			Reason:    ReasonShuttingDown,
			Retryable: false,
			cause:     ErrShuttingDown,
		}
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		reason := classifySQLState(pgErr.Code)
		return &Error{
			Op:        op,
			Reason:    reason,
			Code:      pgErr.Code,
			Retryable: isRetryableSQLState(pgErr.Code),
			cause:     pgErr,
		}
	}

	if errors.Is(err, ErrSchemaIncompatible) {
		return &Error{
			Op:        op,
			Reason:    ReasonSchemaIncompatible,
			Retryable: false,
			cause:     ErrSchemaIncompatible,
		}
	}
	if errors.Is(err, ErrSchemaMissing) {
		return &Error{
			Op:        op,
			Reason:    ReasonSchemaMissing,
			Retryable: false,
			cause:     ErrSchemaMissing,
		}
	}
	if errors.Is(err, ErrPermissionDenied) {
		return &Error{
			Op:        op,
			Reason:    ReasonPermissionDenied,
			Retryable: false,
			cause:     ErrPermissionDenied,
		}
	}

	if isTimeoutError(err) {
		cause := error(ErrDatabaseTimeout)
		if errors.Is(err, context.DeadlineExceeded) {
			cause = context.DeadlineExceeded
		}
		return &Error{
			Op:        op,
			Reason:    ReasonDatabaseTimeout,
			Retryable: false,
			cause:     cause,
		}
	}

	if errors.Is(err, context.Canceled) {
		return &Error{
			Op:        op,
			Reason:    ReasonDatabaseUnavailable,
			Retryable: false,
			cause:     context.Canceled,
		}
	}

	return &Error{
		Op:        op,
		Reason:    ReasonDatabaseUnavailable,
		Retryable: isTransientTransportError(err),
		cause:     ErrDatabaseUnavailable,
	}
}

// ReasonOf returns the Section 14 readiness failure reason for err, or "" if
// err is nil or is an application/query-level SQLSTATE error (such as 23505 or 40001)
// that does not represent a readiness failure.
func ReasonOf(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrJobNotFound) || errors.Is(err, domain.ErrValidation) {
		return ""
	}
	var storeErr *Error
	if errors.As(err, &storeErr) {
		return storeErr.Reason
	}
	classified := ClassifyError("", err)
	if errors.As(classified, &storeErr) {
		return storeErr.Reason
	}
	return ""
}

// SQLState extracts the SQLSTATE code from err when available.
func SQLState(err error) string {
	if err == nil {
		return ""
	}
	var storeErr *Error
	if errors.As(err, &storeErr) && storeErr.Code != "" {
		return storeErr.Code
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code
	}
	return ""
}

// IsRetryable reports whether err represents a transient SQLSTATE (40001, 40P01,
// 57P03, or Class 08 connection exception) or transient dial/transport drop.
// Permission denied, schema missing/incompatible, shutdown, constraint
// violations, and expired/canceled contexts are not retryable.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var storeErr *Error
	if errors.As(err, &storeErr) {
		return storeErr.Retryable
	}

	err = stripSensitiveDriverWrappers(err)

	if errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrJobNotFound) || errors.Is(err, domain.ErrValidation) {
		return false
	}

	if errors.Is(err, ErrShuttingDown) || errors.Is(err, puddle.ErrClosedPool) {
		return false
	}
	if isTimeoutError(err) || errors.Is(err, context.Canceled) {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return isRetryableSQLState(pgErr.Code)
	}

	return isTransientTransportError(err)
}

func classifySQLState(code string) string {
	switch code {
	case "42501", "28000", "28P01":
		return ReasonPermissionDenied
	case "3F000", "42P01", "42703":
		return ReasonSchemaMissing
	case "57014":
		return ReasonDatabaseTimeout
	case "57P01", "57P02", "57P03", "3D000":
		return ReasonDatabaseUnavailable
	default:
		if strings.HasPrefix(code, "08") {
			return ReasonDatabaseUnavailable
		}
		return ""
	}
}

func isRetryableSQLState(code string) bool {
	switch code {
	case "40001", "40P01", "57P03":
		return true
	default:
		return strings.HasPrefix(code, "08")
	}
}

func isTimeoutError(err error) bool {
	if errors.Is(err, ErrDatabaseTimeout) || errors.Is(err, context.DeadlineExceeded) || pgconn.Timeout(err) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isTransientTransportError(err error) bool {
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, pgconn.ErrConnClosed) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ENETUNREACH) ||
		errors.Is(err, syscall.EHOSTUNREACH) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) && !opErr.Timeout() {
		return true
	}
	var dnsErr *net.DNSError
	return errors.As(err, &dnsErr) && !dnsErr.Timeout()
}

// stripSensitiveDriverWrappers removes *pgconn.ConnectError (which embeds
// *pgconn.Config including Password and prints userinfo in Error()) and
// *pgconn.ParseConfigError (which embeds the raw ConnString).
func stripSensitiveDriverWrappers(err error) error {
	for {
		var connErr *pgconn.ConnectError
		if errors.As(err, &connErr) {
			inner := connErr.Unwrap()
			if inner == nil {
				return ErrDatabaseUnavailable
			}
			err = inner
			continue
		}
		var parseErr *pgconn.ParseConfigError
		if errors.As(err, &parseErr) {
			return ErrDatabaseUnavailable
		}
		return err
	}
}

func sanitizeCause(reason string, cause error) error {
	if cause == nil {
		return sentinelForReason(reason)
	}
	cause = stripSensitiveDriverWrappers(cause)
	if errors.Is(cause, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(cause, context.Canceled) {
		return context.Canceled
	}
	var pgErr *pgconn.PgError
	if errors.As(cause, &pgErr) {
		return pgErr
	}
	if sentinel := sentinelForReason(reason); sentinel != nil {
		return sentinel
	}
	return ErrDatabaseUnavailable
}

func sentinelForReason(reason string) error {
	switch reason {
	case ReasonDatabaseUnavailable:
		return ErrDatabaseUnavailable
	case ReasonDatabaseTimeout:
		return ErrDatabaseTimeout
	case ReasonSchemaMissing:
		return ErrSchemaMissing
	case ReasonSchemaIncompatible:
		return ErrSchemaIncompatible
	case ReasonPermissionDenied:
		return ErrPermissionDenied
	case ReasonShuttingDown:
		return ErrShuttingDown
	default:
		return nil
	}
}
