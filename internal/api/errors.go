package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/bos-code/flowcore/internal/domain"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

var (
	// ErrConflict indicates that an idempotency key was reused with a different
	// normalized job specification.
	ErrConflict = errors.New("idempotency_conflict")

	// ErrNotFound indicates that the requested job does not exist.
	ErrNotFound = errors.New("job_not_found")
)

// ErrorDetail provides structured, sanitized field-level validation context.
type ErrorDetail struct {
	Field   string `json:"field,omitempty"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// APIErrorBody is the inner payload of all structured HTTP error responses.
type APIErrorBody struct {
	Code      string        `json:"code"`
	Message   string        `json:"message"`
	RequestID string        `json:"request_id"`
	Details   []ErrorDetail `json:"details,omitempty"`
}

// APIErrorResponse is the top-level JSON envelope for all HTTP error responses.
type APIErrorResponse struct {
	Error APIErrorBody `json:"error"`
}

type classifiedError struct {
	statusCode int
	code       string
	message    string
	details    []ErrorDetail
}

func invalidJSONError(message string) classifiedError {
	return classifiedError{
		statusCode: http.StatusBadRequest,
		code:       "invalid_json",
		message:    message,
	}
}

func classifyValidationError(err error, defaultCode, defaultMessage string) (classifiedError, bool) {
	var valErr *domain.ValidationError
	if errors.As(err, &valErr) && valErr != nil {
		code := defaultCode
		msg := defaultMessage
		if valErr.Code == "invalid_job_id" {
			code = "invalid_job_id"
			msg = "job_id must be a valid canonical UUID"
		}
		return classifiedError{
			statusCode: http.StatusBadRequest,
			code:       code,
			message:    msg,
			details: []ErrorDetail{
				{
					Field:   valErr.Field,
					Code:    valErr.Code,
					Message: valErr.Message,
				},
			},
		}, true
	}

	if errors.Is(err, domain.ErrValidation) {
		return classifiedError{
			statusCode: http.StatusBadRequest,
			code:       defaultCode,
			message:    defaultMessage,
		}, true
	}

	return classifiedError{}, false
}

func classifyStoreError(err error) classifiedError {
	if err == nil {
		return classifiedError{
			statusCode: http.StatusInternalServerError,
			code:       "internal_error",
			message:    "internal server error",
		}
	}

	// Note: when integrating wt/p3-store, also match postgres.ErrIdempotencyConflict
	// and postgres.ErrJobNotFound here.
	if errors.Is(err, ErrConflict) {
		return classifiedError{
			statusCode: http.StatusConflict,
			code:       "idempotency_conflict",
			message:    "idempotency key was already used with a different job specification",
		}
	}
	if errors.Is(err, ErrNotFound) {
		return classifiedError{
			statusCode: http.StatusNotFound,
			code:       "job_not_found",
			message:    "job not found",
		}
	}

	if ce, ok := classifyValidationError(err, "validation_error", "request validation failed"); ok {
		return ce
	}

	if errors.Is(err, postgres.ErrShuttingDown) {
		return classifiedError{
			statusCode: http.StatusServiceUnavailable,
			code:       "shutting_down",
			message:    "service is shutting down",
		}
	}
	if errors.Is(err, postgres.ErrDatabaseTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return classifiedError{
			statusCode: http.StatusServiceUnavailable,
			code:       "database_timeout",
			message:    "database request timed out",
		}
	}
	if errors.Is(err, postgres.ErrPermissionDenied) ||
		errors.Is(err, postgres.ErrSchemaMissing) ||
		errors.Is(err, postgres.ErrSchemaIncompatible) {
		return classifiedError{
			statusCode: http.StatusServiceUnavailable,
			code:       "service_unavailable",
			message:    "service temporarily unavailable",
		}
	}
	if errors.Is(err, postgres.ErrDatabaseUnavailable) {
		return classifiedError{
			statusCode: http.StatusServiceUnavailable,
			code:       "database_unavailable",
			message:    "database temporarily unavailable",
		}
	}

	var pgStoreErr *postgres.Error
	if errors.As(err, &pgStoreErr) {
		switch pgStoreErr.Reason {
		case postgres.ReasonShuttingDown:
			return classifiedError{
				statusCode: http.StatusServiceUnavailable,
				code:       "shutting_down",
				message:    "service is shutting down",
			}
		case postgres.ReasonDatabaseTimeout:
			return classifiedError{
				statusCode: http.StatusServiceUnavailable,
				code:       "database_timeout",
				message:    "database request timed out",
			}
		case postgres.ReasonPermissionDenied, postgres.ReasonSchemaMissing, postgres.ReasonSchemaIncompatible:
			return classifiedError{
				statusCode: http.StatusServiceUnavailable,
				code:       "service_unavailable",
				message:    "service temporarily unavailable",
			}
		case postgres.ReasonDatabaseUnavailable:
			return classifiedError{
				statusCode: http.StatusServiceUnavailable,
				code:       "database_unavailable",
				message:    "database temporarily unavailable",
			}
		}
	}

	return classifiedError{
		statusCode: http.StatusInternalServerError,
		code:       "internal_error",
		message:    "internal server error",
	}
}

func serviceUnavailableError() classifiedError {
	return classifiedError{
		statusCode: http.StatusServiceUnavailable,
		code:       "service_unavailable",
		message:    "service temporarily unavailable",
	}
}

func writeJSON(w http.ResponseWriter, statusCode int, reqID string, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		fallback := APIErrorResponse{
			Error: APIErrorBody{
				Code:      "internal_error",
				Message:   "internal server error",
				RequestID: reqID,
			},
		}
		body, _ = json.Marshal(fallback)
		statusCode = http.StatusInternalServerError
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if reqID != "" {
		w.Header().Set("X-Request-Id", reqID)
	}
	w.WriteHeader(statusCode)
	_, _ = w.Write(append(body, '\n'))
}

func writeError(w http.ResponseWriter, reqID string, ce classifiedError) {
	writeJSON(w, ce.statusCode, reqID, APIErrorResponse{
		Error: APIErrorBody{
			Code:      ce.code,
			Message:   ce.message,
			RequestID: reqID,
			Details:   ce.details,
		},
	})
}
