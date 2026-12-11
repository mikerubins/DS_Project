package executor

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/sm"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

func cmd(t *testing.T, text string) *pb.Command {
	t.Helper()
	c := &pb.Command{}
	if err := prototext.Unmarshal([]byte(text), c); err != nil {
		t.Fatal(err)
	}
	return c
}

// start runs an executor over the empty state until the test ends.
func start(t *testing.T) *Executor {
	ctx, cancel := context.WithCancel(context.Background())
	e := New(sm.NewState())
	go e.Run(ctx)
	t.Cleanup(cancel)
	return e
}

// submit fails the test on executor errors. Application errors are results.
func submit(t *testing.T, e *Executor, c *pb.Command) *pb.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, err := e.Submit(ctx, c)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	return r
}

func TestSameAsExecute(t *testing.T) {
	cmds := []string{
		`write { mutations { task_id:"a" set:{priority:3} condition:{version:0} } }`,
		`read { task_id:"a" }`,
		`write {
			mutations { task_id:"a" modify_fields:{title:"Review"} condition:{version:1} }
			mutations { task_id:"a" append_participants:{participants:["x"]} condition:{version:2} }
			mutations { task_id:"b" set:{priority:3} }
		}`,
		`read { sort:{field:FIELD_PRIORITY} task_ids_only:true }`,
		`write {
			mutations { task_id:"a" set:{} }
			mutations { task_id:"a" delete:true condition:{version:3} }
		}`, // Failed precondition on the staged version 4 rolls back the set.
		`read { prefix:"" }`,
		`write { mutations { task_id:"a" delete:true condition:{version:3} } }`,
		`read { task_id:"a" }`, // NOT_FOUND
	}
	e, ref := start(t), sm.NewState()
	for _, c := range cmds {
		got := submit(t, e, cmd(t, c))
		if want := sm.Execute(ref, cmd(t, c)); !proto.Equal(got, want) {
			t.Errorf("%s:\n got %v\nwant %v", c, got, want)
		}
	}
}

func TestConcurrentIncrements(t *testing.T) {
	e := start(t)
	created := submit(t, e, cmd(t, `write { mutations { task_id:"c" set:{
		title:"Review" description:"notes" participants:["x","y"] priority:3 completed:true
	} } }`))
	if created.Code != pb.Code_CODE_OK || len(created.Changes) != 1 ||
		!created.Changes[0].Created || created.Changes[0].Entry.GetVersion() != 1 {
		t.Fatalf("create: %v", created)
	}
	want := proto.CloneOf(created.Changes[0].Entry)
	const n = 200
	want.Version += n
	increment := cmd(t, `write { mutations { task_id:"c" append_participants:{} } }`)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r, err := e.Submit(ctx, increment)
			if err != nil || r == nil || r.Code != pb.Code_CODE_OK {
				t.Errorf("Submit: %v %v", r, err)
			}
		}()
	}
	wg.Wait()
	r := submit(t, e, cmd(t, `read { task_id:"c" }`))
	if !proto.Equal(r, &pb.Result{Entries: []*pb.Entry{want}}) {
		t.Fatalf("read after %d increments: got %v, want %v", n, r, want)
	}
}

func TestTimeout(t *testing.T) {
	e := New(sm.NewState()) // Run not started: a command can never be executed
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := e.Submit(ctx, cmd(t, `read { prefix: "" }`))
	if err != context.DeadlineExceeded {
		t.Fatalf("Submit without Run: err = %v, want context.DeadlineExceeded", err)
	}
}

func TestSubmitAlreadyCanceled(t *testing.T) {
	e := New(sm.NewState())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	r, err := e.Submit(ctx, cmd(t, `write { mutations { task_id:"a" set:{} } }`))
	if err != context.Canceled || r != nil || len(e.queue) != 0 {
		t.Fatalf("Submit with canceled context: got %v, %v, queued %d", r, err, len(e.queue))
	}
}

func TestSubmitCancellation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		queued int
		want   pb.Code
	}{
		{"full queue", QueueLen, pb.Code_CODE_NOT_FOUND},
		{"awaiting reply", 0, pb.Code_CODE_OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := New(sm.NewState())
				read := cmd(t, `read { task_id:"a" }`)
				for range tc.queued {
					e.queue <- newRequest(read)
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go func() {
					synctest.Wait() // Run has not started, so Submit is blocked.
					cancel()
				}()
				r, err := e.Submit(ctx, cmd(t, `write { mutations { task_id:"a" set:{} } }`))
				if err != context.Canceled || r != nil {
					t.Fatalf("canceled Submit: got %v, %v", r, err)
				}

				// A queued write must finish even though nobody will read its reply.
				go e.Run(t.Context())
				if got := submit(t, e, read); got.Code != tc.want {
					t.Fatalf("read after cancellation: got %v, want %v", got, tc.want)
				}
			})
		})
	}
}

func TestSubmitAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New(sm.NewState())
		ctx, stop := context.WithCancel(t.Context())
		go e.Run(ctx)
		synctest.Wait()
		stop()
		<-e.stopped

		r, err := e.Submit(t.Context(), cmd(t, `read {}`))
		if err != ErrStopped || r != nil || len(e.queue) != 0 {
			t.Fatalf("Submit after stop: got %v, %v, queued %d", r, err, len(e.queue))
		}
	})
}

func TestStopReleasesWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New(sm.NewState())
		read := cmd(t, `read {}`)
		for range QueueLen - 1 {
			e.queue <- newRequest(read)
		}
		// One submission takes the last slot and awaits its reply. The other
		// waits to enqueue. Both must be released by the same shutdown.
		errs := make(chan error, 2)
		for range 2 {
			go func() {
				r, err := e.Submit(t.Context(), read)
				if r != nil {
					t.Errorf("unexpected result: %v", r)
				}
				errs <- err
			}()
		}
		synctest.Wait()
		if len(e.queue) != QueueLen || len(errs) != 0 {
			t.Fatal("expected two waiting submissions and a full queue")
		}
		ctx, stop := context.WithCancel(t.Context())
		stop()
		go e.Run(ctx)
		for range 2 {
			if err := <-errs; err != ErrStopped {
				t.Errorf("Submit: got %v, want ErrStopped", err)
			}
		}
	})
}

func TestConcurrentReplies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := New(sm.NewState())
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		var wg sync.WaitGroup
		for i := range 32 {
			id := strconv.Itoa(i)
			create := cmd(t, `write { mutations { task_id:"`+id+`" set:{} } }`)
			wg.Go(func() {
				r, err := e.Submit(ctx, create)
				if err != nil || len(r.GetChanges()) != 1 || r.Changes[0].Entry.GetTaskId() != id {
					t.Errorf("task %s received %v, %v", id, r, err)
				}
			})
		}
		synctest.Wait() // All callers are waiting before any replies are sent.
		go e.Run(t.Context())
		wg.Wait()
	})
}
