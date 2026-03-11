// Package errs maps domain errors to gRPC status codes.
package errs

import (
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Common sentinel domain errors. Services return these and the transport
// layer maps them with Map.
var (
	ErrInvalidArg         = errors.New("invalid argument")
	ErrNotFound           = errors.New("not found")
	ErrAlreadyExists      = errors.New("already exists")
	ErrUnauthenticated    = errors.New("unauthenticated")
	ErrPermissionDenied   = errors.New("permission denied")
	ErrFailedPrecondition = errors.New("failed precondition")
	ErrConflict           = errors.New("conflict")
	ErrUnavailable        = errors.New("unavailable")
)

// Invalid returns a status.Error with codes.InvalidArgument.
func Invalid(msg string) error { return status.Error(codes.InvalidArgument, msg) }

// NotFound returns a status.Error with codes.NotFound.
func NotFound(msg string) error { return status.Error(codes.NotFound, msg) }

// AlreadyExists returns a status.Error with codes.AlreadyExists.
func AlreadyExists(msg string) error { return status.Error(codes.AlreadyExists, msg) }

// Unauthenticated returns a status.Error with codes.Unauthenticated.
func Unauthenticated(msg string) error { return status.Error(codes.Unauthenticated, msg) }

// PermissionDenied returns a status.Error with codes.PermissionDenied.
func PermissionDenied(msg string) error { return status.Error(codes.PermissionDenied, msg) }

// FailedPrecondition returns a status.Error with codes.FailedPrecondition.
func FailedPrecondition(msg string) error { return status.Error(codes.FailedPrecondition, msg) }

// internalError keeps the original cause for server-side logging while reporting
// a generic "internal error" message to clients.
type internalError struct {
	cause error
}

func (e *internalError) Error() string {
	if e.cause == nil {
		return "internal error"
	}
	return "internal error: " + e.cause.Error()
}

func (e *internalError) Unwrap() error { return e.cause }

func (e *internalError) GRPCStatus() *status.Status {
	return status.New(codes.Internal, "internal error")
}

// Internal wraps err in an error that reports codes.Internal to clients while
// preserving the original cause for server logs (via errors.Unwrap or %v).
func Internal(err error) error {
	return &internalError{cause: err}
}

// Map converts a domain error to a gRPC status error.
// Unknown errors are wrapped in Internal so the cause is preserved.
func Map(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok && status.Code(err) != codes.Unknown {
		return err
	}
	switch {
	case errors.Is(err, ErrInvalidArg):
		return Invalid(err.Error())
	case errors.Is(err, ErrNotFound):
		return NotFound(err.Error())
	case errors.Is(err, ErrAlreadyExists):
		return AlreadyExists(err.Error())
	case errors.Is(err, ErrUnauthenticated):
		return Unauthenticated(err.Error())
	case errors.Is(err, ErrPermissionDenied):
		return PermissionDenied(err.Error())
	case errors.Is(err, ErrFailedPrecondition), errors.Is(err, ErrConflict):
		return FailedPrecondition(err.Error())
	case errors.Is(err, ErrUnavailable):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return Internal(err)
	}
}
