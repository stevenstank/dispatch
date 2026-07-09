package task

import "time"

type State string

const (
	StatePending   State = "pending"
	StateRunning   State = "running"
	StateSucceeded State = "succeeded"
	StateFailed    State = "failed"
	StateCancelled State = "cancelled"
)

type Task struct {
	ID      int
	Command string
}

type Result struct {
	Task      Task
	State     State
	ExitCode  int
	StartedAt time.Time
	EndedAt   time.Time
	Duration  time.Duration
	Error     string
}

func New(id int, command string) Task {
	return Task{
		ID:      id,
		Command: command,
	}
}

func HasFailed(results []Result) bool {
	for _, result := range results {
		if result.State == StateFailed {
			return true
		}
	}

	return false
}

func HasCancelled(results []Result) bool {
	for _, result := range results {
		if result.State == StateCancelled {
			return true
		}
	}

	return false
}
