package protocol

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"

	"github.com/stevenstank/dispatch/internal/task"
)

const (
	TypeRegisterWorker = "register_worker"
	TypeSubmitTasks    = "submit_tasks"
	TypeRunTask        = "run_task"
	TypeTaskOutput     = "task_output"
	TypeTaskResult     = "task_result"
	TypeSubmitResult   = "submit_result"
	TypeError          = "error"
)

type Envelope struct {
	Type          string        `json:"type"`
	WorkerID      int           `json:"worker_id,omitempty"`
	Task          task.Task     `json:"task,omitempty"`
	Tasks         []task.Task   `json:"tasks,omitempty"`
	Result        task.Result   `json:"result,omitempty"`
	Results       []task.Result `json:"results,omitempty"`
	Stream        string        `json:"stream,omitempty"`
	Data          string        `json:"data,omitempty"`
	TimeoutMillis int64         `json:"timeout_millis,omitempty"`
	Error         string        `json:"error,omitempty"`
}

type Encoder struct {
	encoder *json.Encoder
}

type Decoder struct {
	decoder *json.Decoder
}

func NewEncoder(w io.Writer) *Encoder {
	return &Encoder{encoder: json.NewEncoder(w)}
}

func NewDecoder(r io.Reader) *Decoder {
	return &Decoder{decoder: json.NewDecoder(bufio.NewReader(r))}
}

func (e *Encoder) Encode(env Envelope) error {
	if !validType(env.Type) {
		return fmt.Errorf("unknown message type %q", env.Type)
	}

	if err := e.encoder.Encode(env); err != nil {
		return fmt.Errorf("encode %s: %w", env.Type, err)
	}

	return nil
}

func (d *Decoder) Decode() (Envelope, error) {
	var env Envelope
	if err := d.decoder.Decode(&env); err != nil {
		return Envelope{}, fmt.Errorf("decode message: %w", err)
	}
	if !validType(env.Type) {
		return Envelope{}, fmt.Errorf("unknown message type %q", env.Type)
	}

	return env, nil
}

func validType(messageType string) bool {
	switch messageType {
	case TypeRegisterWorker,
		TypeSubmitTasks,
		TypeRunTask,
		TypeTaskOutput,
		TypeTaskResult,
		TypeSubmitResult,
		TypeError:
		return true
	default:
		return false
	}
}
