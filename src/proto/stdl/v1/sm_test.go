package stdlv1_test

import (
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

func TestStateMachineMessageRoundTrips(t *testing.T) {
	read := func(r *pb.Read) *pb.Command {
		return &pb.Command{Kind: &pb.Command_Read{Read: r}}
	}
	write := &pb.Write{Mutations: []*pb.Mutation{
		{
			TaskId: "a", Change: &pb.Mutation_Set{Set: &pb.SetBody{Title: "Study"}},
			Condition: &pb.Condition{Check: &pb.Condition_Version{Version: 0}},
		},
		{
			TaskId: "a",
			Change: &pb.Mutation_ModifyFields{ModifyFields: &pb.ModifyAction{
				Participants: &pb.ParticipantList{}, Completed: proto.Bool(false),
			}},
			Condition: &pb.Condition{Check: &pb.Condition_Version{Version: 1}},
		},
		{TaskId: "b", Change: &pb.Mutation_AppendParticipants{AppendParticipants: &pb.AppendAction{}}},
		{TaskId: "a", Change: &pb.Mutation_Delete{Delete: true},
			Condition: &pb.Condition{Check: &pb.Condition_Exists{Exists: true}}},
	}}
	for _, tc := range []struct {
		name string
		want proto.Message
	}{
		{"omitted selector", read(&pb.Read{})},
		{"completed false", read(&pb.Read{Select: &pb.Read_Completed{Completed: false}})},
		{"empty task list", read(&pb.Read{Select: &pb.Read_TaskIds{TaskIds: &pb.TaskList{}}})},
		{"empty participant list", read(&pb.Read{Select: &pb.Read_Participants{Participants: &pb.ParticipantList{}}})},
		{"empty priority list", read(&pb.Read{Select: &pb.Read_Priorities{Priorities: &pb.PriorityList{}}})},
		{"ordered mutations", &pb.Command{Kind: &pb.Command_Write{Write: write}}},
		{"explicit exists false", &pb.Condition{Check: &pb.Condition_Exists{Exists: false}}},
		{"ordered read entries", &pb.Result{Entries: []*pb.Entry{{TaskId: "b"}, {TaskId: "a"}}}},
		{"ordered changes", &pb.Result{Changes: []*pb.Change{
			{Entry: &pb.Entry{TaskId: "b", Version: 1}, Created: true},
			{Entry: &pb.Entry{TaskId: "a", Version: 2}},
			{Deleted: true},
		}}},
		{"missing task conflict", &pb.Result{Code: pb.Code_CODE_FAILED_PRECONDITION,
			Conflict: &pb.Conflict{TaskId: "a", Index: 1}}},
		{"existing task conflict", &pb.Result{Code: pb.Code_CODE_FAILED_PRECONDITION,
			Conflict: &pb.Conflict{TaskId: "b", CurrentVersion: proto.Int64(3)}}},
		{"explicit zero on the wire", &pb.Conflict{CurrentVersion: proto.Int64(0)}},
		{"version overflow", &pb.Result{Code: pb.Code_CODE_OUT_OF_RANGE, Message: "task version exhausted"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, format := range []struct {
				name      string
				marshal   func(proto.Message) ([]byte, error)
				unmarshal func([]byte, proto.Message) error
			}{
				{"binary", proto.Marshal, proto.Unmarshal},
				{"prototext", prototext.Marshal, prototext.Unmarshal},
			} {
				t.Run(format.name, func(t *testing.T) {
					data, err := format.marshal(tc.want)
					if err != nil {
						t.Fatal(err)
					}
					got := tc.want.ProtoReflect().New().Interface()
					if err := format.unmarshal(data, got); err != nil {
						t.Fatal(err)
					}
					if !proto.Equal(got, tc.want) {
						t.Fatalf("decoded %v, want %v", got, tc.want)
					}
				})
			}
		})
	}
}
