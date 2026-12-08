package httpapi

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/grpcsvc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMixedWrite(t *testing.T) {
	service := newTestRPCClient(t, grpcsvc.New("test"))
	items := []*pb.WriteItem{
		{TaskId: "new", IfVersion: proto.Int64(0), Op: &pb.WriteItem_EntryBody{EntryBody: &pb.SetBody{Title: "New"}}},
		{TaskId: "alpha", IfVersion: proto.Int64(1), Op: &pb.WriteItem_Delete{Delete: true}},
		{TaskId: "beta", Op: &pb.WriteItem_EntryMutable{EntryMutable: &pb.EntryMutables{Action: &pb.EntryMutables_AppendParticipants{AppendParticipants: &pb.AppendAction{Participants: []string{"sam"}}}}}},
	}
	out, err := service.Write(context.Background(), &pb.WriteRequest{Items: items})
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Results) != 3 {
		t.Fatalf("results: %v", out)
	}
	a, b, c := out.Results[0], out.Results[1], out.Results[2]
	if a.GetEntry().GetTaskId() != "new" || !a.Created || b.Entry != nil || !b.Deleted || c.GetEntry().GetTaskId() != "beta" || c.Created {
		t.Fatalf("results: %v", out)
	}
	items[2].IfVersion = proto.Int64(0)
	if _, err = service.Write(context.Background(), &pb.WriteRequest{Items: items}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("explicit zero: %v", err)
	}
	items[1].Op = &pb.WriteItem_Delete{}
	if _, err = service.Write(context.Background(), &pb.WriteRequest{Items: items[:2]}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("false delete: %v", err)
	}
}

type emptyWriteServer struct{ pb.UnimplementedSTDListServer }

func (emptyWriteServer) Write(context.Context, *pb.WriteRequest) (*pb.WriteResponse, error) {
	return &pb.WriteResponse{}, nil
}

func TestWriteRoutes(t *testing.T) {
	handler := newReadTestHandler(t, grpcsvc.New("test"))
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
