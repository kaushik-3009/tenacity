// Package activity is the API available to activity implementations.
//
// Activities run real side effects (LLM calls, tools). They may run more
// than once (at-least-once, ADR-0003); side-effecting activities must pass
// Info.IdempotencyKey to the effector.
package activity

import (
	"context"
	"errors"
	"time"
)

// Info describes the current activity attempt.
type Info struct {
	WorkflowID     string
	RunID          string
	ActivityName   string
	Seq            int64
	Attempt        int
	IdempotencyKey string // identical for every attempt of this activity
	Deadline       time.Time
}

type infoKey struct{}

// WithInfo is used by the worker; activities call GetInfo.
func WithInfo(ctx context.Context, info Info) context.Context {
	return context.WithValue(ctx, infoKey{}, info)
}

// GetInfo returns the Info of the running activity.
func GetInfo(ctx context.Context) Info {
	info, _ := ctx.Value(infoKey{}).(Info)
	return info
}

// Error is an activity error that can opt out of retries. Type and Details
// are recorded in the failure (empty Type = api.FailureApplication), so
// workflow code can tell failure kinds apart.
type Error struct {
	Message      string
	Type         string
	Details      string
	NonRetryable bool
	Cause        error
}

func (e *Error) Error() string { return e.Message }
func (e *Error) Unwrap() error { return e.Cause }

// NewNonRetryableError returns an error that fails the activity immediately.
func NewNonRetryableError(msg string, cause error) error {
	return &Error{Message: msg, NonRetryable: true, Cause: cause}
}

// IsNonRetryable reports whether err opts out of retries.
func IsNonRetryable(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.NonRetryable
}
