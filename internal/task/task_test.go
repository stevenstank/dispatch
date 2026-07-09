package task

import "testing"

func TestNewCreatesTask(t *testing.T) {
	t.Parallel()

	got := New(42, "echo hello")

	if got.ID != 42 {
		t.Fatalf("expected ID 42, got %d", got.ID)
	}
	if got.Command != "echo hello" {
		t.Fatalf("expected command %q, got %q", "echo hello", got.Command)
	}
}

func TestHasFailed(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		results []Result
		want    bool
	}{
		{
			name:    "empty results",
			results: nil,
			want:    false,
		},
		{
			name: "all succeeded",
			results: []Result{
				{State: StateSucceeded},
				{State: StateSucceeded},
			},
			want: false,
		},
		{
			name: "cancelled is not failed",
			results: []Result{
				{State: StateCancelled},
			},
			want: false,
		},
		{
			name: "one failed",
			results: []Result{
				{State: StateSucceeded},
				{State: StateFailed},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := HasFailed(tt.results); got != tt.want {
				t.Fatalf("expected %v, got %v", tt.want, got)
			}
		})
	}
}

func TestHasCancelled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		results []Result
		want    bool
	}{
		{
			name:    "empty results",
			results: nil,
			want:    false,
		},
		{
			name: "failed is not cancelled",
			results: []Result{
				{State: StateFailed},
			},
			want: false,
		},
		{
			name: "one cancelled",
			results: []Result{
				{State: StateSucceeded},
				{State: StateCancelled},
			},
			want: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if got := HasCancelled(tt.results); got != tt.want {
				t.Fatalf("expected %v, got %v", tt.want, got)
			}
		})
	}
}
