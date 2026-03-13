package domain

import "time"

func RetryDelay(baseSeconds int, attempt int) time.Duration {
	if baseSeconds <= 0 {
		baseSeconds = 1
	}

	if attempt <= 0 {
		attempt = 1
	}

	shift := attempt - 1
	if shift > 6 {
		shift = 6
	}

	return time.Duration(baseSeconds*(1<<shift)) * time.Second
}
