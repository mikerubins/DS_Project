// Package executor serializes concurrent submissions through one state machine.
package executor

import (
	"context"
	"errors"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/sm"
)

// QueueLen is the number of commands that may wait; Submit blocks when the
// queue is full.
const QueueLen = 1024

// ErrStopped is returned by Submit once Run has returned.
var ErrStopped = errors.New("executor stopped")

type request struct {
	cmd   *pb.Command
	reply chan *pb.Result
}

func newRequest(cmd *pb.Command) request {
	// Run can deliver its one reply even if the caller has stopped waiting.
	return request{cmd: cmd, reply: make(chan *pb.Result, 1)}
}

// Executor queues concurrent requests for a single Run goroutine.
type Executor struct {
	state   *pb.State
	queue   chan request
	stopped chan struct{}
}

// New transfers ownership of the supplied state to the executor.
func New(state *pb.State) *Executor {
	e := &Executor{state: state}
	e.queue = make(chan request, QueueLen)
	e.stopped = make(chan struct{})
	return e
}

// Submit enqueues cmd and waits for its result. Application failures are
// returned in the result. Callers must treat cmd and returned entries as
// immutable. A queued command may still execute after the caller cancels.
func (e *Executor) Submit(ctx context.Context, cmd *pb.Command) (*pb.Result, error) {
	r := newRequest(cmd)
	if err := e.enqueue(ctx, r); err != nil {
		return nil, err
	}
	return e.await(ctx, r)
}

func (e *Executor) enqueue(ctx context.Context, r request) error {
	// An available queue slot could otherwise win against an already closed channel.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-e.stopped:
		return ErrStopped
	default:
	}
	select {
	case e.queue <- r:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-e.stopped:
		return ErrStopped
	}
}

func (e *Executor) await(ctx context.Context, r request) (*pb.Result, error) {
	select {
	case res := <-r.reply:
		return res, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-e.stopped:
		return nil, ErrStopped
	}
}

// Run owns the state and executes commands in queue order until ctx ends.
// Call it once, in its own goroutine.
func (e *Executor) Run(ctx context.Context) {
	defer close(e.stopped)
	for {
		r, ok := e.next(ctx)
		if !ok {
			return
		}
		e.execute(r)
	}
}

func (e *Executor) next(ctx context.Context) (r request, ok bool) {
	// Check cancellation between commands even when the queue stays busy.
	if ctx.Err() != nil {
		return request{}, false
	}
	select {
	case r := <-e.queue:
		return r, true
	case <-ctx.Done():
		return request{}, false
	}
}

func (e *Executor) execute(r request) {
	res := sm.Execute(e.state, r.cmd)
	r.reply <- res
}
