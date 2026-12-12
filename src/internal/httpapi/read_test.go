package httpapi

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	stdlv1 "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/executor"
	"github.com/mikerubins/DS_Project/stdl/internal/grpcsvc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/prototext"
)

type scriptedReadServer struct {
	stdlv1.UnimplementedTodoListServiceServer
	messages []*stdlv1.ReadResponse
	err      error
}

func (s scriptedReadServer) Read(_ *stdlv1.ReadRequest, stream stdlv1.TodoListService_ReadServer) error {
	for _, message := range s.messages {
		if err := stream.Send(message); err != nil {
			return err
		}
	}
	return s.err
}

func TestReadStreamCompletion(t *testing.T) {
	entry := &stdlv1.ReadResponse{Entry: &stdlv1.Entry{TaskId: "partial"}}
	fin := &stdlv1.ReadResponse{Fin: true}
	deadline := status.Error(codes.DeadlineExceeded, "backend deadline")
	for _, tc := range []struct {
		name, path string
		server     stdlv1.TodoListServiceServer
		wantStatus int
		wantTasks  []string
		wantDetail string
	}{
		{name: "all tasks", path: "/v1/tasks", wantStatus: 200, wantTasks: []string{"alpha", "beta", "gamma"}},
		{name: "completed tasks", path: "/v1/tasks?completed=true", wantStatus: 200, wantTasks: []string{"beta"}},
		{name: "open tasks", path: "/v1/tasks?completed=false", wantStatus: 200, wantTasks: []string{"alpha", "gamma"}},
		{name: "incompatible selectors", path: "/v1/tasks?prefix=&participant=alice", wantStatus: 400, wantDetail: "mutually exclusive"},
		{name: "completion and participant", path: "/v1/tasks?completed=true&participant=alice", wantStatus: 400, wantDetail: "mutually exclusive"},
		{name: "range bounds", path: "/v1/tasks?from=alpha&to=gamma", wantStatus: 200, wantTasks: []string{"alpha", "beta"}},
		{name: "single task", path: "/v1/tasks/alpha", wantStatus: 200, wantTasks: []string{"alpha"}},
		{name: "retired task selector", path: "/v1/tasks?task=alpha", wantStatus: 400, wantDetail: "task-id"},
		{name: "retired sort field", path: "/v1/tasks?sort=-task", wantStatus: 400, wantDetail: "invalid sort"},
		{name: "repeated task-id and limit", path: "/v1/tasks?task-id=gamma&task-id=alpha&sort=task-id&limit=1", wantStatus: 200, wantTasks: []string{"alpha"}},
		{name: "task-id excludes other selectors", path: "/v1/tasks?task-id=beta&prefix=a", wantStatus: 400, wantDetail: "mutually exclusive"},
		{name: "participant OR", path: "/v1/tasks?participant=alice&participant=carol", wantStatus: 200, wantTasks: []string{"alpha", "gamma"}},
		{name: "priority OR", path: "/v1/tasks?priority=1&priority=5", wantStatus: 200, wantTasks: []string{"alpha", "gamma"}},
		{name: "task ID OR", path: "/v1/tasks?task-id=gamma&task-id=beta", wantStatus: 200, wantTasks: []string{"beta", "gamma"}},
		{name: "descending version ties", path: "/v1/tasks?sort=-version", wantStatus: 200, wantTasks: []string{"alpha", "beta", "gamma"}},
		{name: "ascending version", path: "/v1/tasks?sort=version", wantStatus: 200, wantTasks: []string{"alpha", "beta", "gamma"}},
		{name: "combined options", path: "/v1/tasks?completed=false&sort=-priority&limit=1&taskIdsOnly=true", wantStatus: 200, wantTasks: []string{"gamma"}},
		{name: "completed=true&completed=false", path: "/v1/tasks?completed=true&completed=false", wantStatus: 400, wantDetail: "completed"},
		{name: "prefix=a&prefix=a", path: "/v1/tasks?prefix=a&prefix=a", wantStatus: 400, wantDetail: "prefix"},
		{name: "from=a&from=b", path: "/v1/tasks?from=a&from=b", wantStatus: 400, wantDetail: "from"},
		{name: "to=b&to=c", path: "/v1/tasks?to=b&to=c", wantStatus: 400, wantDetail: "to"},
		{name: "prefix=a&priority=2", path: "/v1/tasks?prefix=a&priority=2", wantStatus: 400, wantDetail: "mutually exclusive"},
		{name: "prefix=a&from=b&to=z", path: "/v1/tasks?prefix=a&from=b&to=z", wantStatus: 400, wantDetail: "mutually exclusive"},
		{name: "sort=nonsense", path: "/v1/tasks?sort=nonsense", wantStatus: 400, wantDetail: "invalid sort"},
		{name: "sort=-bogus", path: "/v1/tasks?sort=-bogus", wantStatus: 400, wantDetail: "invalid sort"},
		{name: "sort=", path: "/v1/tasks?sort=", wantStatus: 400, wantDetail: "invalid sort"},
		{name: "byOpen=true", path: "/v1/tasks?byOpen=true", wantStatus: 400, wantDetail: "use completed"},
		{name: "byCompleted=true", path: "/v1/tasks?byCompleted=true", wantStatus: 400, wantDetail: "use completed"},
		{name: "multiple tasks", path: "/v1/tasks?sort=-task-id", wantStatus: 200, wantTasks: []string{"gamma", "beta", "alpha"}},
		{name: "empty collection", path: "/v1/tasks?prefix=no-match", wantStatus: 200, wantTasks: []string{}},
		{name: "missing task", path: "/v1/tasks/missing", wantStatus: 404, wantDetail: "not found"},
		{
			name: "collection EOF without fin", path: "/v1/tasks",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{entry}},
			wantStatus: 503, wantDetail: "ended without fin",
		},
		{
			name: "single EOF without fin", path: "/v1/tasks/alpha",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{entry}},
			wantStatus: 503, wantDetail: "ended without fin",
		},
		{
			name: "RPC error after partial result", path: "/v1/tasks",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{entry}, err: deadline},
			wantStatus: 504, wantDetail: "backend deadline",
		},
		{
			name: "RPC error after fin", path: "/v1/tasks/alpha",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{entry, fin}, err: deadline},
			wantStatus: 504, wantDetail: "backend deadline",
		},
		{
			name: "single fin without entry", path: "/v1/tasks/alpha",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{fin}},
			wantStatus: 500, wantDetail: "expected one entry",
		},
		{
			name: "single with extra entry", path: "/v1/tasks/alpha",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{entry, entry, fin}},
			wantStatus: 500, wantDetail: "expected one entry",
		},
		{
			name: "entry after fin", path: "/v1/tasks",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{fin, entry}},
			wantStatus: 500, wantDetail: "after fin",
		},
		{
			name: "entry on fin", path: "/v1/tasks",
			server:     scriptedReadServer{messages: []*stdlv1.ReadResponse{{Entry: entry.Entry, Fin: true}}},
			wantStatus: 500, wantDetail: "contains an entry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := tc.server
			if service == nil {
				service = newTaskService(t)
			}
			handler := newReadTestHandler(t, service)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil).WithContext(ctx)
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)

			if res.Code != tc.wantStatus {
				t.Fatalf("HTTP status = %d, want %d. Body: %s", res.Code, tc.wantStatus, res.Body)
			}
			if tc.wantDetail != "" {
				var problem rest.Problem
				if err := json.Unmarshal(res.Body.Bytes(), &problem); err != nil {
					t.Fatal(err)
				}
				if res.Header().Get("Content-Type") != "application/problem+json" ||
					problem.Status != tc.wantStatus || problem.Detail == nil ||
					!strings.Contains(*problem.Detail, tc.wantDetail) {
					t.Fatalf("unexpected problem response: %s", res.Body)
				}
				return
			}
			if strings.HasPrefix(req.URL.Path, "/v1/tasks/") {
				var task rest.Entry
				if err := json.Unmarshal(res.Body.Bytes(), &task); err != nil {
					t.Fatal(err)
				}
				if task.TaskId != tc.wantTasks[0] || res.Header().Get("ETag") != "\"1\"" {
					t.Fatalf("unexpected task or ETag: %s, %q", res.Body, res.Header().Get("ETag"))
				}
				return
			}
			var list rest.EntryList
			if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
				t.Fatal(err)
			}
			tasks := make([]string, 0, len(list.Entries))
			for _, task := range list.Entries {
				tasks = append(tasks, task.TaskId)
			}
			if list.Entries == nil || !slices.Equal(tasks, tc.wantTasks) {
				t.Fatalf("unexpected collection: %s, want tasks %v", res.Body, tc.wantTasks)
			}
		})
	}
}

// Give each independent case a fresh executor and known task versions.
func newTaskService(t *testing.T) *grpcsvc.Server {
	t.Helper()
	state := &stdlv1.State{Entries: map[string]*stdlv1.Entry{
		"alpha": {TaskId: "alpha", Title: "Alpha", Participants: []string{"alice", "bob"}, Priority: 1, Version: 1},
		"beta":  {TaskId: "beta", Title: "Beta", Description: "Review notes", Participants: []string{"bob"}, Priority: 3, Completed: true, Version: 1},
		"gamma": {TaskId: "gamma", Title: "Gamma", Participants: []string{"carol"}, Priority: 5, Version: 1},
	}}
	exec := executor.New(state)
	go exec.Run(t.Context())
	return grpcsvc.New(exec)
}

func newTaskHandler(t *testing.T) http.Handler {
	t.Helper()
	return newReadTestHandler(t, newTaskService(t))
}

func newReadTestHandler(t *testing.T, service stdlv1.TodoListServiceServer) http.Handler {
	t.Helper()
	return NewHTTPHandler(newTestRPCClient(t, service), http.NewServeMux())
}

func newTestRPCClient(t *testing.T, service stdlv1.TodoListServiceServer) stdlv1.TodoListServiceClient {
	t.Helper()
	listener := bufconn.Listen(1024 * 1024)
	t.Cleanup(func() { _ = listener.Close() })
	server := grpc.NewServer()
	t.Cleanup(server.Stop)
	stdlv1.RegisterTodoListServiceServer(server, service)
	go func() { _ = server.Serve(listener) }()
	conn, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return stdlv1.NewTodoListServiceClient(conn)
}

func TestInvalidProtoSort(t *testing.T) {
	client := newTestRPCClient(t, newTaskService(t))
	stream, err := client.Read(t.Context(), &stdlv1.ReadRequest{Sort: &stdlv1.SortOrder{Field: 99}})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("unknown sort field: %v", err)
	}
}

func TestReadListSelectors(t *testing.T) {
	client := newTestRPCClient(t, newTaskService(t))
	for _, tc := range []struct {
		name, selector string
		want           []string
	}{
		{"omitted", "", []string{"alpha", "beta", "gamma"}},
		{"empty task IDs", "task_ids {}", nil},
		{"empty participants", "participants {}", nil},
		{"empty priorities", "priorities {}", nil},
		{"task ID union", `task_ids { task_ids: ["gamma", "alpha"] }`, []string{"alpha", "gamma"}},
		{"participant union", `participants { participants: ["carol", "alice"] }`, []string{"alpha", "gamma"}},
		{"priority union", "priorities { priorities: [5, 3] }", []string{"beta", "gamma"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req stdlv1.ReadRequest
			if err := prototext.Unmarshal([]byte(tc.selector), &req); err != nil {
				t.Fatal(err)
			}
			stream, err := client.Read(t.Context(), &req)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range tc.want {
				msg, err := stream.Recv()
				if err != nil || msg.GetFin() || msg.GetEntry().GetTaskId() != id {
					t.Fatalf("want entry %q, got %v, %v", id, msg, err)
				}
			}
			msg, err := stream.Recv()
			if err != nil || !msg.GetFin() || msg.GetEntry() != nil {
				t.Fatalf("want fin alone, got %v, %v", msg, err)
			}
			if msg, err := stream.Recv(); err != io.EOF {
				t.Fatalf("want EOF after fin, got %v, %v", msg, err)
			}
		})
	}
}
