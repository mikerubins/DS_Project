package httpapi

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/grpcsvc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

func TestReturnedEntryShapes(t *testing.T) {
	h := newReadTestHandler(t, grpcsvc.New("test"))
	const emptyAppend = `{"appendParticipants":{"participants":[]}}`
	for _, tc := range []struct {
		method, path, body string
		headers            http.Header
		code               int
		ids                []string
		list, projected    bool
	}{
		{"POST", "/new", "{}", nil, 201, []string{"new"}, false, false},
		{"GET", "/alpha", "", nil, 200, []string{"alpha"}, false, false},
		{"GET", "?participant=bob&sort=-priority", "", nil, 200, []string{"beta", "alpha"}, true, false},
		{"GET", "?participant=bob&sort=-priority&tasksOnly=true", "", nil, 200, []string{"beta", "alpha"}, true, true},
		{"POST", "", `{"entries":[{"task-id":"new","entryBody":{}}]}`, nil, 200, []string{"new"}, true, false},
		{"PATCH", "", `{"ops":[{"task-id":"new","entryMutables":` + emptyAppend + `},{"task-id":"beta","entryMutables":` + emptyAppend + `}]}`, nil, 200, []string{"new", "beta"}, true, false},
		{"PATCH", "/new", emptyAppend, http.Header{"If-None-Match": {"*"}}, 201, []string{"new"}, false, false},
		{"PATCH", "/beta", emptyAppend, http.Header{"If-Match": {`"1"`}}, 200, []string{"beta"}, false, false},
	} {
		res := writeRequest(t, h, tc.method, tc.path, tc.body, tc.headers, tc.code)
		var rows []map[string]any
		if tc.list {
			var list struct{ Entries []map[string]any }
			if err := json.Unmarshal(res.Body.Bytes(), &list); err != nil {
				t.Fatal(err)
			}
			rows = list.Entries
		} else {
			var row map[string]any
			if err := json.Unmarshal(res.Body.Bytes(), &row); err != nil {
				t.Fatal(err)
			}
			rows = []map[string]any{row}
		}
		if len(rows) != len(tc.ids) {
			t.Fatal(res.Body)
		}
		// Check the order on the wire, before map decoding loses member order.
		remaining := res.Body.String()
		if !tc.projected {
			for range rows {
				for _, key := range []string{"task-id", "title", "description", "participants", "priority", "completed", "version"} {
					var found bool
					_, remaining, found = strings.Cut(remaining, `"`+key+`":`)
					if !found {
						t.Fatalf("field order for %s %s: %s", tc.method, tc.path, res.Body)
					}
				}
			}
		}
		for i, row := range rows {
			if row["task-id"] != tc.ids[i] {
				t.Fatal(res.Body)
			}
			if tc.projected {
				if len(row) != 1 {
					t.Fatal(res.Body)
				}
				continue
			}
			if len(row) != 7 {
				t.Fatal(res.Body)
			}
			for _, key := range []string{"title", "description", "participants", "priority", "completed", "version"} {
				if row[key] == nil {
					t.Fatalf("missing %s: %s", key, res.Body)
				}
			}
			if row["task-id"] == "new" && (row["title"] != "" || row["description"] != "" || row["priority"] != 5.0 || row["completed"] != false || len(row["participants"].([]any)) != 0 || row["version"] != 1.0) {
				t.Fatal(res.Body)
			}
			if tc.method == "PATCH" && row["task-id"] == "beta" && (!slices.Equal(row["participants"].([]any), []any{"bob"}) || row["version"] != 2.0) {
				t.Fatal(res.Body)
			}
		}
		if !tc.list && tc.method == "PATCH" {
			want := `"2"`
			if tc.code == 201 {
				want = `"1"`
			}
			if res.Header().Get("ETag") != want {
				t.Fatal(res.Header())
			}
		}
	}
	writeRequest(t, h, "PATCH", "/beta", emptyAppend, http.Header{"If-None-Match": {"*"}}, 412)
}

func TestFlatProtoRead(t *testing.T) {
	c := newTestRPCClient(t, grpcsvc.New("test"))
	descriptor := (&pb.Entry{}).ProtoReflect().Descriptor()
	for i, name := range []string{"title", "description", "participants", "priority", "completed", "version"} {
		if f := descriptor.Fields().ByNumber(protoreflect.FieldNumber(3 + i)); f == nil || string(f.Name()) != name {
			t.Fatal(descriptor)
		}
	}
	if !descriptor.ReservedRanges().Has(2) || !descriptor.ReservedNames().Has("entryBody") {
		t.Fatal(descriptor)
	}
	for _, only := range []bool{true, false} {
		stream, err := c.Read(t.Context(), &pb.ReadRequest{TasksOnly: only, Limit: 1})
		if err != nil {
			t.Fatal(err)
		}
		entries, err := recvEntries(stream)
		if err != nil || len(entries) != 1 {
			t.Fatalf("%v %v", entries, err)
		}
		e := entries[0]
		if only && !proto.Equal(e, &pb.Entry{TaskId: "alpha"}) || !only && (e.TaskId != "alpha" || e.Version != 1 || e.Title != "Alpha" || len(e.Participants) != 2) {
			t.Fatal(e)
		}
	}
}
