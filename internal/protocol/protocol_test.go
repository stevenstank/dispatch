package protocol

import (
	"bytes"
	"testing"
	"time"

	"github.com/stevenstank/dispatch/internal/task"
)

func TestCodecRoundTripEnvelope(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	enc := NewEncoder(&buf)
	dec := NewDecoder(&buf)

	want := Envelope{
		Type:          TypeRunTask,
		WorkerID:      7,
		Task:          task.New(42, "echo hello"),
		TimeoutMillis: int64((2 * time.Second) / time.Millisecond),
	}

	if err := enc.Encode(want); err != nil {
		t.Fatalf("encode: %v", err)
	}

	got, err := dec.Decode()
	if err != nil {
		t.Fatalf("decode: %v", err)
	}

	if got.Type != want.Type {
		t.Fatalf("expected type %q, got %q", want.Type, got.Type)
	}
	if got.WorkerID != want.WorkerID {
		t.Fatalf("expected worker ID %d, got %d", want.WorkerID, got.WorkerID)
	}
	if got.Task != want.Task {
		t.Fatalf("expected task %#v, got %#v", want.Task, got.Task)
	}
	if got.TimeoutMillis != want.TimeoutMillis {
		t.Fatalf("expected timeout %d, got %d", want.TimeoutMillis, got.TimeoutMillis)
	}
}

func TestCodecRejectsUnknownMessageType(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	enc := NewEncoder(&buf)

	if err := enc.Encode(Envelope{Type: "surprise"}); err == nil {
		t.Fatal("expected unknown message type error")
	}
}
