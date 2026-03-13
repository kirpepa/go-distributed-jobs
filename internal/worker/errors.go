package worker

import (
	"errors"
	"fmt"
)

type RetryableError struct {
	err error
}

func (e *RetryableError) Error() string {
	return fmt.Sprintf("retryable: %v", e.err)
}

func (e *RetryableError) Unwrap() error {
	return e.err
}

type PermanentError struct {
	err error
}

func (e *PermanentError) Error() string {
	return fmt.Sprintf("permanent: %v", e.err)
}

func (e *PermanentError) Unwrap() error {
	return e.err
}

func Retryable(err error) error {
	if err == nil {
		return nil
	}

	var target *RetryableError
	if errors.As(err, &target) {
		return err
	}

	return &RetryableError{err: err}
}

func Permanent(err error) error {
	if err == nil {
		return nil
	}

	var target *PermanentError
	if errors.As(err, &target) {
		return err
	}

	return &PermanentError{err: err}
}

func IsPermanent(err error) bool {
	var target *PermanentError
	return errors.As(err, &target)
}

func ShouldRetry(err error) bool {
	if err == nil {
		return false
	}

	return !IsPermanent(err)
}
