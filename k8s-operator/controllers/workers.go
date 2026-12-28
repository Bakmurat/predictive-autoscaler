package controllers

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// running is since when each reconcile has been running (Alive).
type running struct {
	mu    sync.Mutex
	since map[string]time.Time
}

func (r *running) begin(key string) (end func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.since == nil {
		r.since = map[string]time.Time{}
	}
	r.since[key] = time.Now()
	return func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.since, key)
	}
}

func (r *running) longerThan(d time.Duration) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, since := range r.since {
		if time.Since(since) > d {
			return true
		}
	}
	return false
}

// WorkersEnv is how many autoscalers are decided at the same time. The forecasting service has two places for requests for each
// (FORECAST_ADMISSION, which the chart sets with it) and refuses more: one that the operator has given up holds its place until it ends.
const WorkersEnv = "OPERATOR_WORKERS"

// More than sixteen only make the forecasting service compute for sixteen at once: it computes one forecast after the other.
const (
	defaultWorkers = 8
	maxWorkers     = 16
)

// WorkersFromEnv is the number in WorkersEnv, defaultWorkers without one. Anything but a whole number from 1 to maxWorkers is an
// error: the operator then does not start.
func WorkersFromEnv() (int, error) {
	v := strings.TrimSpace(os.Getenv(WorkersEnv))
	if v == "" {
		return defaultWorkers, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > maxWorkers {
		return 0, fmt.Errorf("%s must be a whole number from 1 to %d, not %q", WorkersEnv, maxWorkers, v)
	}
	return n, nil
}
