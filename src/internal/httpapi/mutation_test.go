package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"testing"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"google.golang.org/protobuf/proto"
)

// Exercise the same single-task fixture with task-id alongside its fields.
func batchFixture(t *testing.T, list, id, body string) string {
	t.Helper()
	var item map[string]any
	if err := json.Unmarshal([]byte(body), &item); err != nil {
		t.Fatal(err)
	}
	item["task-id"] = id
	data, err := json.Marshal(map[string]any{list: []any{item}})
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestRejectInvalidWriteBodies(t *testing.T) {
	// A request forwarded to this server would return 500. These errors must
	// be caught by the HTTP boundary, even if an invalid item follows a valid one.
	h := newReadTestHandler(t, emptyWriteServer{})
	for _, method := range []string{"POST", "PATCH"} {
		for _, path := range []string{"/beta", ""} {
			for _, body := range []string{"", "null", "[]", "{} {}"} {
				writeRequest(t, h, method, path, body, nil, 400)
			}
		}
	}
	for _, body := range []string{
		`{"name":"old","title":"new"}`, `{"version":0}`, `{"entryBody":{"title":"old"}}`, `{"title":null}`, `{"completed":null}`,
		`{"priority":0}`, `{"priority":6}`, `{"participants":[null]}`,
		`{"participants":["a","b","c","d","e","f"]}`,
	} {
		writeRequest(t, h, "POST", "/beta", body, nil, 400)
		writeRequest(t, h, "POST", "", batchFixture(t, "entries", "beta", body), nil, 400)
	}
	for _, body := range []string{
		`{}`, `{"modifyFields":{}}`, `{"modifyFields":null}`,
		`{"modifyFields":{"title":"ok"},"appendParticipants":null}`,
		`{"modifyFields":null,"appendParticipants":{"participants":["a"]}}`,
		`{"modifyFields":{"title":"ok"},"appendParticipants":{"participants":["a"]}}`,
		`{"appendParticipants":{}}`,
		`{"appendParticipants":{"participants":null}}`, `{"appendParticipants":{"participants":[null]}}`,
		`{"modifyFields":{"title":null}}`, `{"modifyFields":{"description":null,"title":"ok"}}`,
		`{"modifyFields":{"priority":null,"title":"ok"}}`, `{"modifyFields":{"priority":0}}`,
		`{"modifyFields":{"priority":6}}`, `{"modifyFields":{"completed":null}}`,
		`{"modifyFields":{"participants":null}}`,
		`{"modifyFields":{"participants":["a"],"appendParticipants":["b"]}}`,
		`{"modifyFields":{"appendParticipants":["sam"],"title":"ok"}}`,
		`{"modifyFields":{"name":"old","title":"new"}}`, `{"modifyFields":{"appendParticipants":[]}}`, `{"modifyFields":{"appendParticipants":true,"title":"ok"}}`,
		`{"entryMutables":{"appendParticipants":{"participants":["a"]}}}`,
		`{"modifyFields":{"entryBody":{"priority":2},"priority":2}}`,
		`{"modifyFields":{"version":1,"priority":2}}`,
		`{"incrementVersion":false,"modifyFields":{"title":"ok"}}`,
	} {
		writeRequest(t, h, "PATCH", "/beta", body, nil, 400)
		writeRequest(t, h, "PATCH", "", batchFixture(t, "ops", "beta", body), nil, 400)
	}
	for _, key := range []string{"nameMutable", "descriptionMutable", "participantsMutable", "priorityMutable", "completedMutable", "versionMutable"} {
		writeRequest(t, h, "PATCH", "/beta", fmt.Sprintf(`{"modifyFields":{"title":"ok","%s":false}}`, key), nil, 400)
	}
	for _, tc := range []struct{ method, list, fields, retired string }{
		{"POST", "entries", `"title":"ok"`, "entryBody"},
		{"PATCH", "ops", `"modifyFields":{"title":"ok"}`, "entryMutables"},
	} {
		for _, list := range []string{"[]", "null", "{}", "false"} {
			writeRequest(t, h, tc.method, "", fmt.Sprintf(`{"%s":%s}`, tc.list, list), nil, 400)
		}
		for _, item := range []string{
			`null`, `{}`, `[]`, `42`,
			fmt.Sprintf(`{"task":"old",%s}`, tc.fields),
			fmt.Sprintf(`{"taskId":"old",%s}`, tc.fields),
			fmt.Sprintf(`{%s}`, tc.fields),
			fmt.Sprintf(`{"task-id":null,%s}`, tc.fields),
			fmt.Sprintf(`{"task-id":"",%s}`, tc.fields),
			fmt.Sprintf(`{"task-id":"bad",%s,"version":1}`, tc.fields),
			fmt.Sprintf(`{"task-id":"bad",%s,"ifversion":7}`, tc.fields),
			fmt.Sprintf(`{"task-id":"bad","%s":null}`, tc.retired),
			fmt.Sprintf(`{"task-id":"bad","%s":{%s}}`, tc.retired, tc.fields),
			fmt.Sprintf(`{"task-id":"bad",%s,"%s":{}}`, tc.fields, tc.retired),
		} {
			body := fmt.Sprintf(`{"%s":[{"task-id":"beta",%s},%s]}`, tc.list, tc.fields, item)
			writeRequest(t, h, tc.method, "", body, nil, 400)
		}
	}
	writeRequest(t, h, "POST", "", `{"entries":[{"task-id":"beta","modifyFields":{"title":"wrong action"}}]}`, nil, 400)
	writeRequest(t, h, "POST", "", `{"entries":[{"task-id":"beta","entrybody":{"title":"old"}}]}`, nil, 400)
	writeRequest(t, h, "PATCH", "", `{"ops":[{"task-id":"beta","title":"misplaced","appendParticipants":{"participants":[]}}]}`, nil, 400)
}

func TestPatchPropertyPresence(t *testing.T) {
	for _, tc := range []struct {
		patch, title, description string
		completed                 bool
		priority                  int32
		people                    []string
	}{
		{`{"participants":[]}`, "Beta", "Review notes", true, 3, []string{}},
		{`{"priority":1}`, "Beta", "Review notes", true, 1, []string{"bob"}},
		{`{"completed":false,"title":"","description":""}`, "", "", false, 3, []string{"bob"}},
		{`{"participants":["x","y"]}`, "Beta", "Review notes", true, 3, []string{"x", "y"}},
		{`{"title":"study","participants":["a","b","c","d","e"]}`, "study", "Review notes", true, 3, []string{"a", "b", "c", "d", "e"}},
	} {
		h := newTaskHandler(t)
		res := writeRequest(t, h, "PATCH", "/beta", `{"modifyFields":`+tc.patch+"}", http.Header{"If-Match": {`"1"`}}, 200)
		var entry rest.Entry
		if err := json.Unmarshal(res.Body.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		b := entry
		if b.Title != tc.title || b.Completed != tc.completed ||
			b.Description != tc.description || b.Priority != tc.priority ||
			b.Participants == nil || !slices.Equal(b.Participants, tc.people) || b.Version != 2 || res.Header().Get("ETag") != `"2"` {
			t.Errorf("patch %s returned %s, ETag %s", tc.patch, res.Body, res.Header().Get("ETag"))
		}

		body := fmt.Sprintf(`{"ops":[{"task-id":"beta","ifVersion":1,"modifyFields":%s}]}`, tc.patch)
		batch := writeRequest(t, newTaskHandler(t), "PATCH", "", body, nil, 200)
		var list rest.EntryList
		if err := json.Unmarshal(batch.Body.Bytes(), &list); err != nil || !reflect.DeepEqual(list.Entries, []rest.Entry{entry}) {
			t.Fatalf("single %s, batch %s", res.Body, batch.Body)
		}
	}

	h := newTaskHandler(t)
	batch := `{"ops":[{"task-id":"beta","ifVersion":1,"appendParticipants":{"participants":["x"]}},{"task-id":"alpha","ifExists":true,"modifyFields":{"participants":["y"]}}]}`
	res := writeRequest(t, h, "PATCH", "", batch, nil, 200)
	var list rest.EntryList
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Entries) != 2 || list.Entries[0].TaskId != "beta" || list.Entries[1].TaskId != "alpha" ||
		!slices.Equal(list.Entries[0].Participants, []string{"bob", "x"}) ||
		!slices.Equal(list.Entries[1].Participants, []string{"y"}) ||
		list.Entries[0].Version != 2 || list.Entries[1].Version != 2 {
		t.Fatal(res.Body)
	}
	for _, m := range []string{
		`{"appendParticipants":{"participants":["a","b","c","d"]}}`,
		`{"modifyFields":{"priority":3,"appendParticipants":["a","b","c","d"]}}`,
	} {
		writeRequest(t, newTaskHandler(t), "PATCH", "/alpha", m, nil, 400)
	}
}

func TestDirectPatchValidation(t *testing.T) {
	c := newTestRPCClient(t, newTaskService(t))
	names := func(v ...string) *pb.ParticipantList { return &pb.ParticipantList{Participants: v} }
	modify := func(p *pb.ModifyAction) *pb.Op {
		return &pb.Op{TaskId: "beta", Action: &pb.Op_ModifyFields{ModifyFields: p}}
	}
	appendNames := func(v ...string) *pb.Op {
		return &pb.Op{TaskId: "beta", Action: &pb.Op_AppendParticipants{AppendParticipants: &pb.AppendAction{Participants: v}}}
	}
	for _, tc := range []struct {
		name  string
		patch *pb.Op
		code  codes.Code
	}{
		{"no selection", &pb.Op{TaskId: "beta"}, codes.InvalidArgument},
		{"empty modify", modify(&pb.ModifyAction{}), codes.InvalidArgument},
		{"zero priority", modify(&pb.ModifyAction{Priority: proto.Int32(0)}), codes.InvalidArgument},
		{"high priority", modify(&pb.ModifyAction{Priority: proto.Int32(6)}), codes.InvalidArgument},

		{"oversize replacement", modify(&pb.ModifyAction{Participants: names("1", "2", "3", "4", "5", "6")}), codes.InvalidArgument},
		{"standalone oversize result", appendNames("1", "2", "3", "4", "5"), codes.InvalidArgument},
		{"two fields", modify(&pb.ModifyAction{Title: proto.String(""), Completed: proto.Bool(false)}), codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := c.Write(t.Context(), &pb.WriteRequest{Ops: []*pb.Op{tc.patch}})
			if status.Code(err) != tc.code {
				t.Fatalf("got %v, want %v", err, tc.code)
			}
			if tc.code == codes.OK {
				b := out.Results[0].Entry
				if b.Title != "" || b.Completed || b.Priority != 3 || b.Version != 2 || !slices.Equal(b.Participants, []string{"bob"}) {
					t.Fatal(b)
				}
			}
		})
	}
}

type recordingWriteClient struct {
	pb.STDListClient
	batches []*pb.WriteRequest
}

func (c *recordingWriteClient) Write(ctx context.Context, req *pb.WriteRequest, opts ...grpc.CallOption) (*pb.WriteResponse, error) {
	c.batches = append(c.batches, req)
	return c.STDListClient.Write(ctx, req, opts...)
}

func TestBatchSetOneWrite(t *testing.T) {
	client := &recordingWriteClient{STDListClient: newTestRPCClient(t, newTaskService(t))}
	h := NewHTTPHandler(client, http.NewServeMux())
	res := writeRequest(t, h, "POST", "", `{"entries":[
		{"task-id":"new","title":"Study","description":"Notes","participants":["x","y"],"priority":2,"completed":true,"ifVersion":0},
		{"task-id":"beta","ifExists":true},
		{"task-id":"new","title":"","completed":false,"participants":[],"ifVersion":1}
	]}`, nil, 200)
	if len(client.batches) != 1 || len(client.batches[0].Ops) != 3 {
		t.Fatal(client.batches)
	}
	ops := client.batches[0].Ops
	if ops[0].IfVersion == nil || ops[0].GetIfVersion() != 0 || !ops[1].IfExists ||
		ops[1].GetSet() == nil || ops[1].GetSet().Priority != nil || ops[2].GetIfVersion() != 1 {
		t.Fatal(ops)
	}
	want := []rest.Entry{
		{TaskId: "new", Title: "Study", Description: "Notes", Participants: []string{"x", "y"}, Priority: 2, Completed: true, Version: 1},
		{TaskId: "beta", Participants: []string{}, Priority: 5, Version: 2},
		{TaskId: "new", Participants: []string{}, Priority: 5, Version: 2},
	}
	var list rest.EntryList
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil || !reflect.DeepEqual(list.Entries, want) {
		t.Fatalf("ordered replacements: %s", res.Body)
	}
}

func TestSeparateEditAndAppendInOneBatch(t *testing.T) {
	client := &recordingWriteClient{STDListClient: newTestRPCClient(t, newTaskService(t))}
	h := NewHTTPHandler(client, http.NewServeMux())
	res := writeRequest(t, h, "PATCH", "", `{"ops":[
		{"task-id":"beta","ifVersion":1,"modifyFields":{"title":"","completed":false}},
		{"task-id":"beta","ifExists":true,"appendParticipants":{"participants":["sam"]}}
	]}`, nil, 200)
	if len(client.batches) != 1 || len(client.batches[0].Ops) != 2 {
		t.Fatal(client.batches)
	}
	first, second := client.batches[0].Ops[0], client.batches[0].Ops[1]
	edit := first.GetModifyFields()
	if first.TaskId != "beta" || first.GetIfVersion() != 1 || edit == nil || edit.Title == nil || *edit.Title != "" || edit.Completed == nil || *edit.Completed || edit.Priority != nil || edit.Participants != nil {
		t.Fatal(first)
	}
	if second.TaskId != "beta" || !second.IfExists || !slices.Equal(second.GetAppendParticipants().GetParticipants(), []string{"sam"}) {
		t.Fatal(second)
	}
	want := []rest.Entry{
		{TaskId: "beta", Description: "Review notes", Participants: []string{"bob"}, Priority: 3, Version: 2},
		{TaskId: "beta", Description: "Review notes", Participants: []string{"bob", "sam"}, Priority: 3, Version: 3},
	}
	var list rest.EntryList
	if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil || !reflect.DeepEqual(list.Entries, want) {
		t.Fatalf("ordered edit and append: %s", res.Body)
	}
}

func TestRenamedJSONProperties(t *testing.T) {
	h := newTaskHandler(t)
	for _, tc := range []struct {
		method, path, body, id, title string
		code                          int
	}{
		{"POST", "/new", `{"title":"Study","priority":2}`, "new", "Study", 201},
		{"GET", "/alpha", "", "alpha", "Alpha", 200},
	} {
		res := writeRequest(t, h, tc.method, tc.path, tc.body, nil, tc.code)
		var entry map[string]json.RawMessage
		if err := json.Unmarshal(res.Body.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		if string(entry["task-id"]) != fmt.Sprintf("%q", tc.id) || string(entry["title"]) != fmt.Sprintf("%q", tc.title) || entry["task"] != nil || entry["taskId"] != nil || entry["name"] != nil || entry["entryBody"] != nil {
			t.Fatal(res.Body)
		}
	}
}
