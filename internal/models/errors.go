package models

import (
	"errors"
	"net/http"
)

var (
	ErrBadRequest                     = errors.New("bad request")
	ErrNotFound                       = errors.New("not found")
	ErrConflict                       = errors.New("conflict")
	ErrInternal                       = errors.New("internal server error")
	ErrHttpIdempotencyKeyConflict     = errors.New("idempotency key conflict")
	ErrOrderIdempotencyUpdateConflict = errors.New("order idempotency update conflict")
	ErrPublishConfirmNacked           = errors.New("publish confirm nacked")
	ErrStatusChangeNotAllowed         = errors.New("status change not allowed")
)

// StatusCode returns the HTTP status associated with err.
func StatusCode(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, ErrBadRequest):
		return http.StatusBadRequest
	case errors.Is(err, ErrNotFound):
		return http.StatusNotFound
	case errors.Is(err, ErrConflict), errors.Is(err, ErrHttpIdempotencyKeyConflict):
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}
