package grpcsvc

import (
	"context"
	"errors"
	"testing"
	"time"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/executor"
	"github.com/mikerubins/DS_Project/stdl/internal/sm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func testServer(t *testing.T, state *pb.State) *Server {
	t.Helper()
	exec := executor.New(state)
	go exec.Run(t.Context())
	return New(exec)
}

type testStream struct {
	grpc.ServerStream
	ctx  context.Context
	send func(*pb.ReadResponse) error
}

func (s testStream) Context() context.Context      { return s.ctx }
func (s testStream) Send(r *pb.ReadResponse) error { return s.send(r) }

func TestReadWhileWriting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := testServer(t, sm.NewState())
	var create, edit pb.WriteRequest
	parseText(t, `ops:{task_id:"a" set:{title:"first"}}
		ops:{task_id:"b" set:{participants:["original"]}}`, &create)
	parseText(t, `ops:{task_id:"a" delete:true}
		ops:{task_id:"b" append_participants:{participants:["later"]}}`, &edit)
	created, err := server.Write(ctx, &create)
	if err != nil {
		t.Fatal(err)
	}
	before := proto.CloneOf(created)
	var messages []*pb.ReadResponse
	stream := testStream{ctx: ctx, send: func(msg *pb.ReadResponse) error {
		messages = append(messages, msg)
		if len(messages) == 1 {
			// The first send cannot finish until a second RPC completes.
			updated, err := server.Write(ctx, &edit)
			if err != nil || !updated.Results[0].Deleted || updated.Results[1].Entry.Version != 2 {
				t.Fatalf("write during stream: %v, %v", updated, err)
			}
		}
		return nil
	}}
	if err := server.Read(&pb.ReadRequest{}, stream); err != nil {
		t.Fatal(err)
	}
	if len(messages) != 3 || !proto.Equal(messages[0], &pb.ReadResponse{Entry: before.Results[0].Entry}) ||
		!proto.Equal(messages[1], &pb.ReadResponse{Entry: before.Results[1].Entry}) ||
		!proto.Equal(messages[2], &pb.ReadResponse{Fin: true}) || !proto.Equal(created, before) {
		t.Fatalf("stream or earlier write result changed: %v, %v", messages, created)
	}
}

func TestReadSendFailure(t *testing.T) {
	server := testServer(t, sm.NewState())
	var create pb.WriteRequest
	parseText(t, `ops:{task_id:"a" set:{}}`, &create)
	if _, err := server.Write(t.Context(), &create); err != nil {
		t.Fatal(err)
	}
	disconnected := errors.New("stream disconnected")
	for _, failAt := range []int{1, 2} {
		sends := 0
		stream := testStream{ctx: t.Context(), send: func(msg *pb.ReadResponse) error {
			sends++
			if msg.Fin != (sends == 2) {
				t.Fatalf("unexpected message %d: %v", sends, msg)
			}
			if sends == failAt {
				return disconnected
			}
			return nil
		}}
		if err := server.Read(&pb.ReadRequest{}, stream); err != disconnected || sends != failAt {
			t.Fatalf("failure on send %d: got %d sends, %v", failAt, sends, err)
		}
	}
}

func TestExecutorErrors(t *testing.T) {
	if err := executorError(errors.New("unexpected failure")); status.Code(err) != codes.Internal {
		t.Fatalf("unexpected executor error: %v", err)
	}
	var write pb.WriteRequest
	parseText(t, `ops:{task_id:"a" set:{}}`, &write)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	expired, stop := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer stop()
	for _, tc := range []struct {
		ctx  context.Context
		want codes.Code
	}{
		{canceled, codes.Canceled},
		{expired, codes.DeadlineExceeded},
		{t.Context(), codes.Unavailable},
	} {
		t.Run(tc.want.String(), func(t *testing.T) {
			exec := executor.New(sm.NewState())
			if tc.want == codes.Unavailable {
				exec.Run(canceled) // Wait for termination before submitting.
			} else {
				go exec.Run(t.Context())
			}
			server := New(exec)
			stream := testStream{ctx: tc.ctx, send: func(msg *pb.ReadResponse) error {
				t.Fatalf("unexpected response: %v", msg)
				return nil
			}}
			if err := server.Read(&pb.ReadRequest{}, stream); status.Code(err) != tc.want {
				t.Fatalf("Read: %v", err)
			}
			if res, err := server.Write(tc.ctx, &write); status.Code(err) != tc.want || res != nil {
				t.Fatalf("Write: %v, %v", res, err)
			}
			if tc.want != codes.Unavailable {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				if res, err := server.Write(ctx, &write); err != nil || !res.Results[0].Created {
					t.Fatalf("follow-up write: %v, %v", res, err)
				}
			}
		})
	}
}
