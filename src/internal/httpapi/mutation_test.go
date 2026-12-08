package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/grpcsvc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"google.golang.org/protobuf/proto"
)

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
		writeRequest(t, h, "POST", "", fmt.Sprintf(`{"entries":[{"task-id":"beta","entryBody":%s}]}`, body), nil, 400)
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
		writeRequest(t, h, "PATCH", "", fmt.Sprintf(`{"ops":[{"task-id":"beta","entryMutables":%s}]}`, body), nil, 400)
	}
	for _, key := range []string{"nameMutable", "descriptionMutable", "participantsMutable", "priorityMutable", "completedMutable", "versionMutable"} {
		writeRequest(t, h, "PATCH", "/beta", fmt.Sprintf(`{"modifyFields":{"title":"ok","%s":false}}`, key), nil, 400)
	}
	for _, tc := range []struct{ method, list, field, valid string }{
		{"POST", "entries", "entryBody", "{}"},
		{"PATCH", "ops", "entryMutables", `{"modifyFields":{"title":"ok"}}`},
	} {
		for _, item := range []string{
			fmt.Sprintf(`{"task":"old","%s":%s}`, tc.field, tc.valid),
			fmt.Sprintf(`{"taskId":"old","%s":%s}`, tc.field, tc.valid),
			`null`, `{}`, `{"task-id":"bad"}`,
			fmt.Sprintf(`{"%s":%s}`, tc.field, tc.valid),
			fmt.Sprintf(`{"task-id":null,"%s":%s}`, tc.field, tc.valid),
			fmt.Sprintf(`{"task-id":"bad","%s":null}`, tc.field),
			fmt.Sprintf(`{"task-id":"bad","%s":%s,"version":1}`, tc.field, tc.valid),
		} {
			body := fmt.Sprintf(`{"%s":[{"task-id":"beta","%s":%s},%s]}`, tc.list, tc.field, tc.valid, item)
			writeRequest(t, h, tc.method, "", body, nil, 400)
		}
	}
}

func TestPatchPropertyPresence(t *testing.T) {
	h := newReadTestHandler(t, grpcsvc.New("test"))
	for _, tc := range []struct {
		patch, title, description string
		completed                 bool
		priority                  int32
		people                    []string
	}{
		{`{"participants":[]}`, "Beta", "dummy beta task (dummy from test)", true, 3, []string{}},
		{`{"priority":1}`, "Beta", "dummy beta task (dummy from test)", true, 1, []string{"bob"}},
		{`{"completed":false,"title":"","description":""}`, "", "", false, 3, []string{"bob"}},
		{`{"participants":["x","y"]}`, "Beta", "dummy beta task (dummy from test)", true, 3, []string{"x", "y"}},
		{`{"title":"study","participants":["a","b","c","d","e"]}`, "study", "dummy beta task (dummy from test)", true, 3, []string{"a", "b", "c", "d", "e"}},
	} {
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
	}

	batch := `{"ops":[{"task-id":"beta","ifVersion":1,"entryMutables":{"appendParticipants":{"participants":["x"]}}},{"task-id":"alpha","ifExists":true,"entryMutables":{"modifyFields":{"participants":["y"]}}}]}`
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
		writeRequest(t, h, "PATCH", "/alpha", m, nil, 400)
	}
}

func TestDirectPatchValidation(t *testing.T) {
	c := newTestRPCClient(t, grpcsvc.New("test"))
	names := func(v ...string) *pb.ParticipantList { return &pb.ParticipantList{Participants: v} }
	modify := func(p *pb.ModifyAction) *pb.EntryMutables {
		return &pb.EntryMutables{Action: &pb.EntryMutables_ModifyFields{ModifyFields: p}}
	}
	appendNames := func(v ...string) *pb.EntryMutables {
		return &pb.EntryMutables{Action: &pb.EntryMutables_AppendParticipants{AppendParticipants: &pb.AppendAction{Participants: v}}}
	}
	for _, tc := range []struct {
		name  string
		patch *pb.EntryMutables
		code  codes.Code
	}{
		{"no selection", &pb.EntryMutables{}, codes.InvalidArgument},
		{"empty modify", modify(&pb.ModifyAction{}), codes.InvalidArgument},
		{"zero priority", modify(&pb.ModifyAction{Priority: proto.Int32(0)}), codes.InvalidArgument},
		{"high priority", modify(&pb.ModifyAction{Priority: proto.Int32(6)}), codes.InvalidArgument},

		{"oversize replacement", modify(&pb.ModifyAction{Participants: names("1", "2", "3", "4", "5", "6")}), codes.InvalidArgument},
		{"standalone oversize result", appendNames("1", "2", "3", "4", "5"), codes.InvalidArgument},
		{"two fields", modify(&pb.ModifyAction{Title: proto.String(""), Completed: proto.Bool(false)}), codes.OK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := c.Write(t.Context(), &pb.WriteRequest{Items: []*pb.WriteItem{{TaskId: "beta", Op: &pb.WriteItem_EntryMutable{EntryMutable: tc.patch}}}})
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

func TestSeparateEditAndAppendInOneBatch(t *testing.T) {
	client := &recordingWriteClient{STDListClient: newTestRPCClient(t, grpcsvc.New("test"))}
	h := NewHTTPHandler(client, http.NewServeMux())
	writeRequest(t, h, "PATCH", "", `{"ops":[
		{"task-id":"beta","ifVersion":1,"entryMutables":{"modifyFields":{"title":"","completed":false}}},
		{"task-id":"beta","ifExists":true,"entryMutables":{"appendParticipants":{"participants":["sam"]}}}
	]}`, nil, 200)
	if len(client.batches) != 1 || len(client.batches[0].Items) != 2 {
		t.Fatal(client.batches)
	}
	first, second := client.batches[0].Items[0], client.batches[0].Items[1]
	edit := first.GetEntryMutable().GetModifyFields()
	if first.TaskId != "beta" || first.GetIfVersion() != 1 || edit == nil || edit.Title == nil || *edit.Title != "" || edit.Completed == nil || *edit.Completed || edit.Priority != nil || edit.Participants != nil {
		t.Fatal(first)
	}
	if second.TaskId != "beta" || !second.IfExists || !slices.Equal(second.GetEntryMutable().GetAppendParticipants().GetParticipants(), []string{"sam"}) {
		t.Fatal(second)
	}
}

func TestRenamedJSONProperties(t *testing.T) {
	h := newReadTestHandler(t, grpcsvc.New("test"))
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
