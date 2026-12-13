package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const setJSON = `{"priority":2}`
const modifyJSON = `{"modifyFields":{"title":"updated","completed":true}}`
const appendJSON = `{"appendParticipants":{"participants":["sam"]}}`

func writeRequest(t *testing.T, h http.Handler, method, path, body string, headers http.Header, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/v1/tasks"+path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	for key, values := range headers {
		for _, v := range values {
			req.Header.Add(key, v)
		}
	}
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != want {
		t.Fatalf("%s %s: got %d, want %d: %s", method, path, res.Code, want, res.Body)
	}
	if want >= 400 {
		var problem rest.Problem
		if res.Header().Get("Content-Type") != "application/problem+json" || json.Unmarshal(res.Body.Bytes(), &problem) != nil || problem.Status != want || problem.Detail == nil {
			t.Fatalf("invalid Problem: %v %s", res.Header(), res.Body)
		}
	}
	return res
}

func TestSingleTaskVersions(t *testing.T) {
	for _, tc := range []struct {
		name, method, path, body string
		headers                  http.Header
		status                   int
		version                  int64
	}{
		{"create", "POST", "/new", setJSON, nil, 201, 1},
		{"replace", "POST", "/alpha", setJSON, http.Header{"If-Match": {`"1"`}}, 200, 2},
		{"absent condition", "POST", "/new", setJSON, http.Header{"If-None-Match": {"*"}}, 201, 1},
		{"modify two fields", "PATCH", "/alpha", modifyJSON, http.Header{"If-Match": {"*"}}, 200, 2},
		{"append", "PATCH", "/alpha", appendJSON, nil, 200, 2},
		{"append creates", "PATCH", "/new", appendJSON, nil, 201, 1},
		{"patch missing", "PATCH", "/new", modifyJSON, http.Header{"If-None-Match": {"*"}}, 201, 1},
		{"stale", "PATCH", "/alpha", modifyJSON, http.Header{"If-Match": {`"2"`}}, 412, 0},
		{"exists failed", "POST", "/new", setJSON, http.Header{"If-Match": {"*"}}, 412, 0},
		{"absence failed", "POST", "/alpha", setJSON, http.Header{"If-None-Match": {"*"}}, 412, 0},
		{"weak existing", "PATCH", "/alpha", modifyJSON, http.Header{"If-Match": {`W/"1"`}}, 412, 0},
		{"weak missing", "DELETE", "/new", "", http.Header{"If-Match": {`W/"1"`}}, 412, 0},
		{"delete existing", "DELETE", "/alpha", "", http.Header{"If-Match": {"*"}}, 204, 0},
		{"delete create condition", "DELETE", "/new", "", http.Header{"If-None-Match": {"*"}}, 204, 0},
		{"delete failed", "DELETE", "/alpha", "", http.Header{"If-None-Match": {"*"}}, 412, 0},
		{"read initial version", "GET", "/alpha", "", nil, 200, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTaskHandler(t)
			res := writeRequest(t, h, tc.method, tc.path, tc.body, tc.headers, tc.status)
			if tc.version > 0 {
				var entry rest.Entry
				if err := json.Unmarshal(res.Body.Bytes(), &entry); err != nil {
					t.Fatal(err)
				}
				b := entry
				if b.Version != tc.version || res.Header().Get("ETag") != fmt.Sprintf(`"%d"`, tc.version) {
					t.Fatalf("returned version and ETag: %s %v", res.Body, res.Header())
				}
				if tc.body == modifyJSON && (b.Title != "updated" || !b.Completed) {
					t.Fatalf("field modification: %s", res.Body)
				}
				if tc.body == appendJSON {
					want := []string{"alice", "bob", "sam"}
					if tc.status == 201 {
						want = []string{"sam"}
						if b.Priority != 5 || b.Completed || b.Title != "" || b.Description != "" {
							t.Fatal(res.Body)
						}
					}
					if b.Participants == nil || !slices.Equal(b.Participants, want) {
						t.Fatalf("append: %s", res.Body)
					}
				}
			} else if res.Header().Get("ETag") != "" {
				t.Fatalf("unexpected ETag: %v", res.Header())
			}
			if tc.status == 204 && res.Body.Len() != 0 {
				t.Fatalf("delete returned %s", res.Body)
			}
			if tc.status == 412 {
				var p rest.Problem
				if err := json.Unmarshal(res.Body.Bytes(), &p); err != nil {
					t.Fatal(err)
				}
				if !strings.Contains(*p.Detail, "operation 0") || !strings.Contains(*p.Detail, "task-id "+strconv.Quote(tc.path[1:])) {
					t.Fatalf("conflict identity: %s", res.Body)
				}
				if tc.path == "/alpha" && (p.Current == nil || *p.Current != 1) || tc.path == "/new" && p.Current != nil {
					t.Fatalf("conflict current: %s", res.Body)
				}
			}
		})
	}
}

func TestRejectConditionalHeaders(t *testing.T) {
	h := newTaskHandler(t)
	for _, value := range []string{"", " \t", "1", `"1`, `1"`, `""1""`, `"0"`, `"-1"`, `"+1"`, `"01"`, `" 1"`, `"1","2"`, `W/1`, `W/"x"`, `"9223372036854775808"`} {
		t.Run("match "+value, func(t *testing.T) {
			writeRequest(t, h, "POST", "/alpha", setJSON, http.Header{"If-Match": {value}}, 400)
		})
	}
	for _, headers := range []http.Header{
		{"If-None-Match": {""}},
		{"If-None-Match": {`"1"`}},
		{"If-None-Match": {`"*"`}},
		{"If-Match": {"*"}, "If-None-Match": {"*"}},
		{"If-Match": {""}, "If-None-Match": {"*"}},
		{"If-Match": {`"1"`, `"1"`}},
		{"If-None-Match": {"*", "*"}},
	} {
		writeRequest(t, h, "DELETE", "/alpha", "", headers, 400)
	}
	header := http.Header{"If-Match": {"*"}}
	writeRequest(t, h, "POST", "", `{"entries":[{"task-id":"alpha"}]}`, header, 400)
	writeRequest(t, h, "PATCH", "", `{"ops":[{"task-id":"alpha","modifyFields":{"title":"edit"}}]}`, header, 400)
	writeRequest(t, h, "DELETE", "?task-id=alpha", "", header, 400)

}

func TestRejectVersionAssignments(t *testing.T) {
	h := newTaskHandler(t)
	for _, tc := range []struct{ method, path, body string }{
		{"POST", "/alpha", `{"entryBody":{"version":0}}`},
		{"POST", "", `{"entries":[{"task-id":"a"},{"task-id":"b","version":null}]}`},
		{"PATCH", "/alpha", `{"entryMutables":{"modifyFields":{"entryBody":{"version":7}}}}`},
		{"PATCH", "", `{"ops":[{"task-id":"a","modifyFields":{"nameMutable":true,"versionMutable":false,"entryBody":{"title":"edit"}}}]}`},
		{"PATCH", "/alpha", `{"entryMutables":{"incrementVersion":true}}`},
		{"PATCH", "/alpha", `{"entryMutables":{"incrementVersion":false,"appendParticipants":{"participants":["sam"]}}}`},
	} {
		writeRequest(t, h, tc.method, tc.path, tc.body, nil, 400)
	}
}

func TestBatchWriteConditions(t *testing.T) {
	for _, method := range []string{"POST", "PATCH"} {
		for _, tc := range []struct {
			name, task, condition string
			code                  int
			version               int64
		}{
			{"omitted", "alpha", "", 200, 2},
			{"explicit zero", "alpha", `,"ifVersion":0`, 412, 0},
			{"create only", "new", `,"ifVersion":0`, 200, 1},
			{"version matches", "alpha", `,"ifVersion":1`, 200, 2},
			{"missing version", "new", `,"ifVersion":1`, 412, 0},
			{"exists", "alpha", `,"ifExists":true`, 200, 2},
			{"missing", "new", `,"ifExists":true`, 412, 0},
			{"inactive exists", "alpha", `,"ifExists":false,"ifVersion":1`, 200, 2},
			{"negative", "alpha", `,"ifVersion":-1`, 400, 0},
			{"conflict", "new", `,"ifExists":true,"ifVersion":0`, 400, 0},
			{"null version", "alpha", `,"ifVersion":null`, 400, 0},
			{"null exists", "alpha", `,"ifExists":null`, 400, 0},
			{"wrong version type", "alpha", `,"ifVersion":"1"`, 400, 0},
			{"wrong exists type", "alpha", `,"ifExists":1`, 400, 0},
		} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				h := newTaskHandler(t)
				wrapper, op := "entries", `"priority":1`
				if method == "PATCH" {
					wrapper, op = "ops", `"appendParticipants":{"participants":["sam"]}`
				}
				body := fmt.Sprintf(`{"%s":[{"task-id":"beta",%s},{"task-id":"%s",%s%s}]}`, wrapper, op, tc.task, op, tc.condition)
				res := writeRequest(t, h, method, "", body, nil, tc.code)
				if tc.code == 200 {
					var list rest.EntryList
					if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
						t.Fatal(err)
					}
					if len(list.Entries) != 2 || list.Entries[0].TaskId != "beta" ||
						list.Entries[1].TaskId != tc.task || list.Entries[1].Version != tc.version {
						t.Fatalf("batch result: %s", res.Body)
					}
				}
				if tc.code == 412 {
					var p rest.Problem
					if err := json.Unmarshal(res.Body.Bytes(), &p); err != nil {
						t.Fatal(err)
					}
					if !strings.Contains(*p.Detail, "operation 1") || !strings.Contains(*p.Detail, "task-id "+strconv.Quote(tc.task)) ||
						!strings.Contains(*p.Detail, "if") {
						t.Fatalf("batch conflict: %s", res.Body)
					}
					if tc.task == "alpha" && (p.Current == nil || *p.Current != 1) || tc.task == "new" && p.Current != nil {
						t.Fatalf("current: %s", res.Body)
					}
				}
			})
		}
	}
}

func TestBatchRollback(t *testing.T) {
	for _, tc := range []struct {
		method, body string
		code         int
	}{
		{"POST", `{"entries":[
			{"task-id":"beta","title":"first","ifVersion":1},
			{"task-id":"beta","ifVersion":1}
		]}`, 412},
		{"PATCH", `{"ops":[
			{"task-id":"beta","modifyFields":{"title":"first"},"ifVersion":1},
			{"task-id":"beta","appendParticipants":{"participants":[]},"ifVersion":1}
		]}`, 412},
		{"PATCH", `{"ops":[
			{"task-id":"beta","appendParticipants":{"participants":["a","b","c","d"]}},
			{"task-id":"beta","appendParticipants":{"participants":["e"]}}
		]}`, 400},
	} {
		t.Run(tc.method+"/"+strconv.Itoa(tc.code), func(t *testing.T) {
			client := &recordingWriteClient{STDListClient: newTestRPCClient(t, newTaskService(t))}
			h := NewHTTPHandler(client, http.NewServeMux())
			before := writeRequest(t, h, "GET", "", "", nil, 200)
			res := writeRequest(t, h, tc.method, "", tc.body, nil, tc.code)
			if len(client.batches) != 1 || len(client.batches[0].Ops) != 2 {
				t.Fatal(client.batches)
			}
			if tc.code == 412 {
				// The conflict sees the first mutation's version, but GET must still see version 1.
				var p rest.Problem
				if err := json.Unmarshal(res.Body.Bytes(), &p); err != nil || p.Current == nil || *p.Current != 2 ||
					p.Detail == nil || !strings.Contains(*p.Detail, "operation 1") ||
					!strings.Contains(*p.Detail, `task-id "beta"`) || !strings.Contains(*p.Detail, "ifVersion=1") {
					t.Fatal(res.Body)
				}
			}
			after := writeRequest(t, h, "GET", "", "", nil, 200)
			if after.Body.String() != before.Body.String() {
				t.Fatalf("failed batch changed state: before %s, after %s", before.Body, after.Body)
			}
		})
	}
}

func TestDirectWriteConditions(t *testing.T) {
	for _, tc := range []struct {
		name, task string
		version    *int64
		exists     bool
		code       codes.Code
		condition  string
	}{
		{"omitted", "alpha", nil, false, codes.OK, ""},
		{"match", "alpha", proto.Int64(1), false, codes.OK, ""},
		{"create", "new", proto.Int64(0), false, codes.OK, ""},
		{"exists", "alpha", nil, true, codes.OK, ""},
		{"exists failed", "new", nil, true, codes.FailedPrecondition, "ifExists=true"},
		{"stale", "alpha", proto.Int64(9), false, codes.FailedPrecondition, "ifVersion=9"},
		{"zero failed", "alpha", proto.Int64(0), false, codes.FailedPrecondition, "ifVersion=0"},
		{"negative", "alpha", proto.Int64(-1), false, codes.InvalidArgument, ""},
		{"conflict", "new", proto.Int64(0), true, codes.InvalidArgument, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestRPCClient(t, newTaskService(t))
			set := &pb.Op_Set{Set: &pb.SetBody{Priority: proto.Int32(2)}}
			out, err := c.Write(t.Context(), &pb.WriteRequest{Ops: []*pb.Op{
				{TaskId: "beta", Action: set},
				{TaskId: tc.task, IfVersion: tc.version, IfExists: tc.exists, Action: set},
			}})
			if status.Code(err) != tc.code || (err != nil && out != nil) {
				t.Fatalf("write: %v %v", out, err)
			}
			if tc.code == codes.FailedPrecondition {
				d := status.Convert(err).Details()
				if len(d) != 1 {
					t.Fatalf("details: %v", d)
				}
				info, ok := d[0].(*errdetails.ErrorInfo)
				if !ok || info.Reason != "CONDITION_FAILED" || info.Domain != "stdl" ||
					info.Metadata["index"] != "1" || info.Metadata["task_id"] != tc.task || info.Metadata["condition"] != tc.condition {
					t.Fatalf("ErrorInfo: %v", d)
				}
				current, present := info.Metadata["current"]
				if tc.task == "new" && present || tc.task == "alpha" && current != "1" {
					t.Fatalf("current: %v", info.Metadata)
				}
			}
		})
	}
}
