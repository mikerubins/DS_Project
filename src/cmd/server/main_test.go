package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/protobuf/proto"
)

func TestInitialState(t *testing.T) {
	empty, err := initialState("")
	if err != nil || empty.GetEntries() == nil || len(empty.Entries) != 0 {
		t.Fatalf("empty startup: %v, %v", empty, err)
	}
	state, err := initialState("../../etc/sample-snapshot.txtpb")
	if err != nil {
		t.Fatal(err)
	}
	want := &pb.Entry{TaskId: "alpha", Title: "Prepare demo", Participants: []string{"alice", "bob"}, Priority: 1, Version: 2}
	if len(state.Entries) != 3 || !proto.Equal(state.Entries["alpha"], want) {
		t.Fatal(state)
	}
	path := filepath.Join(t.TempDir(), "empty.txtpb")
	if err := os.WriteFile(path, []byte("state {} applied: 17"), 0600); err != nil {
		t.Fatal(err)
	}
	if state, err := initialState(path); err != nil || !proto.Equal(state, empty) {
		t.Fatalf("empty snapshot: %v, %v", state, err)
	}
}

func TestSnapshotErrors(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.txtpb")
	if state, err := initialState(path); !os.IsNotExist(err) || state != nil {
		t.Fatalf("missing snapshot: %v, %v", state, err)
	}
	for _, tc := range []struct{ name, text, detail string }{
		{"syntax", "state {", "decode Snapshot"},
		{"unknown field", "state { tasks {} }", "decode Snapshot"},
		{"empty file", "", "missing snapshot state"},
		{"empty ID", `state { entries { key:"" value:{priority:1 version:1} } }`, "nonempty"},
		{"ID mismatch", `state { entries { key:"a" value:{task_id:"b" priority:1 version:1} } }`, "match task_id"},
		{"version", `state { entries { key:"a" value:{task_id:"a" priority:1 version:0} } }`, "version"},
		{"priority", `state { entries { key:"a" value:{task_id:"a" version:1} } }`, "priority"},
		{"participants", `state { entries { key:"a" value:{task_id:"a" priority:1 version:1 participants:["1","2","3","4","5","6"]} } }`, "participants"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, []byte(tc.text), 0600); err != nil {
				t.Fatal(err)
			}
			state, err := initialState(path)
			if state != nil || err == nil || !strings.Contains(err.Error(), tc.detail) {
				t.Fatalf("got %v, %v, want error containing %q", state, err, tc.detail)
			}
		})
	}
}
