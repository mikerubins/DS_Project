package grpcsvc

import (
	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/protobuf/proto"
	"testing"
)

func TestAppendAtParticipantLimit(t *testing.T) {
	entry := &pb.Entry{TaskId: "full", Participants: []string{"a", "b", "c", "d", "e"}}
	before := proto.CloneOf(entry)
	for _, names := range [][]string{{}, {"f"}} {
		action := &pb.EntryMutables{Action: &pb.EntryMutables_AppendParticipants{AppendParticipants: &pb.AppendAction{Participants: names}}}
		err := applyDummyMutation(entry, action)
		if (err != nil) != (len(names) > 0) || !proto.Equal(entry, before) {
			t.Fatalf("append %v: %v, %v", names, entry, err)
		}
	}
}
