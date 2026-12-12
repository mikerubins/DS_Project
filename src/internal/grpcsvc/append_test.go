package grpcsvc

import (
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestAppendAtParticipantLimit(t *testing.T) {
	entry := &pb.Entry{TaskId: "full", Participants: []string{"a", "b", "c", "d", "e"}, Priority: 5, Version: 1}
	want := proto.CloneOf(entry)
	want.Version++
	server := testServer(t, &pb.State{Entries: map[string]*pb.Entry{"full": entry}})
	for _, tc := range []struct {
		names []string
		code  codes.Code
	}{
		{[]string{"f"}, codes.InvalidArgument},
		{[]string{}, codes.OK},
	} {
		op := &pb.Op{TaskId: "full", Action: &pb.Op_AppendParticipants{AppendParticipants: &pb.AppendAction{Participants: tc.names}}}
		out, err := server.Write(t.Context(), &pb.WriteRequest{Ops: []*pb.Op{op}})
		if status.Code(err) != tc.code || (err != nil && out != nil) {
			t.Fatalf("append %v: %v, %v", tc.names, out, err)
		}
		if err == nil && !proto.Equal(out, &pb.WriteResponse{Results: []*pb.OpResult{{Entry: want}}}) {
			t.Fatalf("empty append after failed append: %v, want %v", out, want)
		}
	}
}
