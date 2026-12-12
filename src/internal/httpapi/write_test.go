package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

func TestRPCWriteVisibilityAndRollback(t *testing.T) {
	client := newTestRPCClient(t, newTaskService(t))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	write := func(text string, code codes.Code) *pb.WriteResponse {
		t.Helper()
		var req pb.WriteRequest
		if err := prototext.Unmarshal([]byte(text), &req); err != nil {
			t.Fatal(err)
		}
		out, err := client.Write(ctx, &req)
		if status.Code(err) != code || (err != nil && out != nil) {
			t.Fatalf("Write %s: got %v, %v, want %v", text, out, err, code)
		}
		return out
	}
	read := func(want *pb.Entry) {
		t.Helper()
		stream, err := client.Read(ctx, &pb.ReadRequest{Select: &pb.ReadRequest_TaskId{TaskId: "missing"}})
		if err != nil {
			t.Fatal(err)
		}
		rows, err := recvEntries(stream)
		if want == nil {
			if status.Code(err) != codes.NotFound || len(rows) != 0 {
				t.Fatalf("expected missing task, got %v, %v", rows, err)
			}
		} else if err != nil || len(rows) != 1 || !proto.Equal(rows[0], want) {
			t.Fatalf("Read: got %v, %v, want %v", rows, err, want)
		}
	}
	read(nil)
	out := write(`ops:{task_id:"missing" if_version:0 set:{title:"Create"}}
		ops:{task_id:"missing" if_version:1 modify_fields:{title:"Edit"}}`, codes.OK)
	if len(out.Results) != 2 || !out.Results[0].Created || out.Results[1].Created ||
		out.Results[0].Entry.Title != "Create" || out.Results[0].Entry.Version != 1 {
		t.Fatal(out)
	}
	want := &pb.Entry{TaskId: "missing", Title: "Edit", Priority: 5, Version: 2}
	if !proto.Equal(out.Results[1].Entry, want) {
		t.Fatal(out)
	}
	read(want)
	write(`ops:{task_id:"missing" delete:true}
		ops:{task_id:"alpha" if_version:99 set:{}}`, codes.FailedPrecondition)
	read(want)
	out = write(`ops:{task_id:"missing" if_version:2 delete:true}`, codes.OK)
	if len(out.Results) != 1 || !out.Results[0].Deleted {
		t.Fatal(out)
	}
	read(nil)
}

func TestConcurrentRPCWrites(t *testing.T) {
	client := newTestRPCClient(t, newTaskService(t))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	const count = 40
	var wg sync.WaitGroup
	replies := make(chan *pb.Entry, count)
	for i := range count {
		wg.Go(func() {
			// Distinct titles expose replies delivered to the wrong caller.
			title := "writer-" + strconv.Itoa(i)
			op := &pb.Op{TaskId: "alpha", Action: &pb.Op_ModifyFields{ModifyFields: &pb.ModifyAction{Title: &title}}}
			out, err := client.Write(ctx, &pb.WriteRequest{Ops: []*pb.Op{op}})
			if err != nil || len(out.GetResults()) != 1 {
				t.Errorf("Write: %v, %v", out, err)
				return
			}
			result := out.Results[0]
			want := &pb.Entry{TaskId: "alpha", Title: title, Priority: 1, Participants: []string{"alice", "bob"}, Version: result.GetEntry().GetVersion()}
			if !proto.Equal(result, &pb.OpResult{Entry: want}) {
				t.Errorf("write %s: got %v, want %v", title, result, want)
				return
			}
			replies <- result.Entry
		})
	}
	wg.Wait()
	close(replies)
	seen := make(map[int64]*pb.Entry)
	for entry := range replies {
		v := entry.Version
		if v < 2 || v > count+1 || seen[v] != nil {
			t.Fatalf("unexpected write version %d", v)
		}
		seen[v] = entry
	}
	stream, err := client.Read(ctx, &pb.ReadRequest{Select: &pb.ReadRequest_TaskId{TaskId: "alpha"}})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := recvEntries(stream)
	if err != nil || len(rows) != 1 || len(seen) != count || !proto.Equal(rows[0], seen[count+1]) {
		t.Fatalf("read after %d distinct writes: %v, %v", len(seen), rows, err)
	}
}

func TestMixedWrite(t *testing.T) {
	service := newTestRPCClient(t, newTaskService(t))
	ops := []*pb.Op{
		{TaskId: "new", IfVersion: proto.Int64(0), Action: &pb.Op_Set{Set: &pb.SetBody{Title: "New"}}},
		{TaskId: "alpha", IfVersion: proto.Int64(1), Action: &pb.Op_Delete{Delete: true}},
		{TaskId: "beta", Action: &pb.Op_AppendParticipants{AppendParticipants: &pb.AppendAction{Participants: []string{"sam"}}}},
		{TaskId: "gamma", Action: &pb.Op_ModifyFields{ModifyFields: &pb.ModifyAction{Participants: &pb.ParticipantList{}}}},
	}
	out, err := service.Write(t.Context(), &pb.WriteRequest{Ops: ops})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Results) != len(ops) {
		t.Fatalf("results: %v", out)
	}
	a, b, c := out.Results[0], out.Results[1], out.Results[2]
	if a.GetEntry().GetTaskId() != "new" || !a.Created || b.Entry != nil || !b.Deleted || c.GetEntry().GetTaskId() != "beta" || c.Created {
		t.Fatalf("results: %v", out)
	}
	last := out.Results[3]
	if last.GetEntry().GetTaskId() != "gamma" || last.Created || last.Entry.Version != 2 || len(last.Entry.Participants) != 0 {
		t.Fatalf("modify result: %v", last)
	}
	// Start fresh so the create and delete both succeed before the third condition fails.
	service = newTestRPCClient(t, newTaskService(t))
	ops[2].IfVersion = proto.Int64(0)
	if _, err = service.Write(t.Context(), &pb.WriteRequest{Ops: ops}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("explicit zero: %v", err)
	}
	stream, err := service.Read(t.Context(), &pb.ReadRequest{})
	if err != nil {
		t.Fatal(err)
	}
	rows, err := recvEntries(stream)
	if err != nil || len(rows) != 3 {
		t.Fatalf("failed mixed batch changed initial tasks: %v, %v", rows, err)
	}
	for i, id := range []string{"alpha", "beta", "gamma"} {
		if rows[i].TaskId != id || rows[i].Version != 1 {
			t.Fatalf("expected %q at version 1, got %v", id, rows[i])
		}
	}
	ops[1].Action = &pb.Op_Delete{}
	if _, err = service.Write(t.Context(), &pb.WriteRequest{Ops: ops[:2]}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("false delete: %v", err)
	}
}

type emptyWriteServer struct {
	pb.UnimplementedTodoListServiceServer
}

func (emptyWriteServer) Write(context.Context, *pb.WriteRequest) (*pb.WriteResponse, error) {
	return &pb.WriteResponse{}, nil
}

func TestWriteRoutes(t *testing.T) {
	for _, tc := range []struct {
		method, path, body string
		code               int
	}{
		{"POST", "/v1/tasks/new", `{"priority":1}`, 201},
		{"POST", "/v1/tasks", `{"entries":[{"task-id":"beta","entryBody":{}},{"task-id":"alpha","entryBody":{}}]}`, 200},
		{"PATCH", "/v1/tasks/alpha", `{"appendParticipants":{"participants":["sam"]}}`, 200},
		{"PATCH", "/v1/tasks", `{"ops":[{"task-id":"alpha","entryMutables":{"appendParticipants":{"participants":["sam"]}}}]}`, 200},
		{"DELETE", "/v1/tasks/alpha", "", 204},
		{"DELETE", "/v1/tasks?task-id=alpha&task-id=alpha&task-id=missing", "", 200},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			handler := newTaskHandler(t)
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			if res.Code != tc.code {
				t.Fatalf("%d: %s", res.Code, res.Body)
			}
			if tc.method == "DELETE" && tc.code == 200 {
				var result rest.DeleteResult
				if err := json.Unmarshal(res.Body.Bytes(), &result); err != nil || result.Deleted != 1 {
					t.Fatalf("delete: %s", res.Body)
				}
			}
			if tc.method == "POST" && tc.code == 200 {
				var list rest.EntryList
				if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil || len(list.Entries) != 2 || list.Entries[0].TaskId != "beta" || list.Entries[1].TaskId != "alpha" {
					t.Fatalf("entries: %s", res.Body)
				}
			}
		})
	}
	res := httptest.NewRecorder()
	newReadTestHandler(t, emptyWriteServer{}).ServeHTTP(res, httptest.NewRequest("DELETE", "/v1/tasks/alpha", nil))
	if res.Code != 500 {
		t.Fatalf("wrong result count: status %d", res.Code)
	}
}
