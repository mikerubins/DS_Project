package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestSetDefaults(t *testing.T) {
	for _, id := range []string{"new", "beta"} {
		code, version := 201, int64(1)
		if id == "beta" {
			code, version = 200, 2
		}
		for _, tc := range []struct {
			body     string
			priority int32
		}{
			{"{}", 5}, {`{"title":"","description":"","participants":[],"completed":false}`, 5},
			{`{"priority":1}`, 1}, {`{"priority":5}`, 5},
		} {
			res := writeRequest(t, newTaskHandler(t), "POST", "/"+id, tc.body, nil, code)
			var single rest.Entry
			if err := json.Unmarshal(res.Body.Bytes(), &single); err != nil {
				t.Fatal(err)
			}
			if res.Header().Get("ETag") != fmt.Sprintf(`"%d"`, version) {
				t.Fatal(res.Header())
			}
			batch := writeRequest(t, newTaskHandler(t), "POST", "", fmt.Sprintf(`{"entries":[{"task-id":%q,"entryBody":%s}]}`, id, tc.body), nil, 200)
			var list rest.EntryList
			if err := json.Unmarshal(batch.Body.Bytes(), &list); err != nil || len(list.Entries) != 1 {
				t.Fatal(batch.Body)
			}
			for _, entry := range []rest.Entry{single, list.Entries[0]} {
				b := entry
				if entry.TaskId != id || b.Title != "" || b.Description != "" || b.Participants == nil || len(b.Participants) != 0 || b.Completed || b.Priority != tc.priority || b.Version != version {
					t.Fatalf("single %s, batch %s", res.Body, batch.Body)
				}
			}
		}
	}
	h := newTaskHandler(t)
	writeRequest(t, h, "POST", "", `{"entries":[{"task-id":"","entryBody":{}}]}`, nil, 400)
	writeRequest(t, h, "GET", "?task-id=", "", nil, 400)
	for _, tc := range []struct {
		headers http.Header
		code    int
	}{
		{nil, 201}, {http.Header{"If-None-Match": {"*"}}, 201}, {http.Header{"If-Match": {"*"}}, 412}, {http.Header{"If-Match": {`"1"`}}, 412},
	} {
		writeRequest(t, newTaskHandler(t), "PATCH", "/missing", modifyJSON, tc.headers, tc.code)
	}
}

func TestDirectSetAndPatchSemantics(t *testing.T) {
	c := newTestRPCClient(t, newTaskService(t))
	for _, tc := range []struct {
		id       string
		priority *int32
		want     int32
		code     codes.Code
	}{
		{"beta", nil, 5, codes.OK}, {"new", proto.Int32(1), 1, codes.OK}, {"new", proto.Int32(5), 5, codes.OK},
		{"new", proto.Int32(0), 0, codes.InvalidArgument}, {"new", proto.Int32(6), 0, codes.InvalidArgument}, {"", nil, 0, codes.InvalidArgument},
	} {
		item := &pb.Op{TaskId: tc.id, Action: &pb.Op_Set{Set: &pb.SetBody{Priority: tc.priority}}}
		out, err := c.Write(t.Context(), &pb.WriteRequest{Ops: []*pb.Op{item}})
		if status.Code(err) != tc.code {
			t.Fatalf("%v: %v", item, err)
		}
		if tc.code == codes.OK {
			b := out.Results[0].Entry
			if b.Priority != tc.want || b.Completed || b.Title != "" || b.Description != "" || len(b.Participants) != 0 {
				t.Fatal(b)
			}
		}
	}
	patch := &pb.Op_ModifyFields{ModifyFields: &pb.ModifyAction{Participants: &pb.ParticipantList{}}}
	for _, tc := range []struct {
		id   string
		v    *int64
		code codes.Code
	}{
		{"beta", nil, codes.OK}, {"missing", nil, codes.OK}, {"missing", proto.Int64(0), codes.OK}, {"missing", proto.Int64(1), codes.FailedPrecondition},
	} {
		c := newTestRPCClient(t, newTaskService(t))
		out, err := c.Write(t.Context(), &pb.WriteRequest{Ops: []*pb.Op{{TaskId: tc.id, IfVersion: tc.v, Action: patch}}})
		if status.Code(err) != tc.code {
			t.Fatal(err)
		}
		if tc.code == codes.OK {
			b := out.Results[0].Entry
			created := tc.id == "missing"
			if out.Results[0].Created != created || len(b.Participants) != 0 {
				t.Fatal(out)
			}
			if created && (b.Version != 1 || b.Priority != 5 || b.Title != "" || b.Description != "" || b.Completed) {
				t.Fatal(b)
			}
			if !created && (b.Version != 2 || b.Priority != 3 || !b.Completed) {
				t.Fatal(b)
			}
		}
	}
}
