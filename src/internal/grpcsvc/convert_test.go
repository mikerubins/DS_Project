package grpcsvc

import (
	"strconv"
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/writecond"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

func parseText(t *testing.T, text string, message proto.Message) {
	t.Helper()
	if err := prototext.Unmarshal([]byte(text), message); err != nil {
		t.Fatal(err)
	}
}

// Check both the converter output and the command a replica would decode.
func checkCommand(t *testing.T, got *pb.Command, wantText string) {
	t.Helper()
	var want, decoded pb.Command
	parseText(t, wantText, &want)
	if !proto.Equal(got, &want) {
		t.Fatalf("command = %v, want %v", got, &want)
	}
	wire, err := proto.Marshal(got)
	if err != nil {
		t.Fatal(err)
	}
	if err := proto.Unmarshal(wire, &decoded); err != nil || !proto.Equal(&decoded, &want) {
		t.Fatalf("decoded command = %v, err = %v, want %v", &decoded, err, &want)
	}
}

func TestReadCommand(t *testing.T) {
	for _, tc := range []struct{ name, fields string }{
		{"omitted selector", ""},
		{"single task", `task_id:"missing"`},
		{"task IDs", `task_ids:{task_ids:["c","a"]}`},
		{"empty task IDs", "task_ids:{}"},
		{"prefix", `prefix:"pre" sort:{field:FIELD_VERSION descending:true} limit:2 task_ids_only:true`},
		{"range", `range:{from:"a" to:"c"} sort:{field:FIELD_PRIORITY descending:false}`},
		{"participants", `participants:{participants:["ann","bob"]}`},
		{"empty participants", "participants:{}"},
		{"priorities", "priorities:{priorities:[5,1]}"},
		{"empty priorities", "priorities:{}"},
		{"incomplete", "completed:false"},
		{"completed", "completed:true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req pb.ReadRequest
			parseText(t, tc.fields, &req)
			got, err := readCommand(&req)
			if err != nil {
				t.Fatal(err)
			}
			checkCommand(t, got, "read {"+tc.fields+"}")
		})
	}
}

func TestInvalidReadCommand(t *testing.T) {
	for _, fields := range []string{`task_id:""`, `task_ids:{task_ids:[""]}`, "limit:-1",
		"priorities:{priorities:[6]}", `range:{from:"c" to:"a"}`, "sort:{field:99}"} {
		var req pb.ReadRequest
		parseText(t, fields, &req)
		if cmd, err := readCommand(&req); status.Code(err) != codes.InvalidArgument || cmd != nil {
			t.Errorf("%s: command = %v, err = %v", fields, cmd, err)
		}
	}
	if cmd, err := readCommand(nil); status.Code(err) != codes.InvalidArgument || cmd != nil {
		t.Errorf("nil request: command = %v, err = %v", cmd, err)
	}
}

func TestWriteCommand(t *testing.T) {
	cases := []struct{ name, op, mutation string }{
		{"set if absent", `task_id:"a" set:{} if_version:0`, `task_id:"a" set:{} condition:{version:0}`},
		{"modify at version", `task_id:"a" modify_fields:{title:"" description:"" completed:false participants:{}} if_version:99`,
			`task_id:"a" modify_fields:{title:"" description:"" completed:false participants:{}} condition:{version:99}`},
		{"empty append", `task_id:"b" append_participants:{} if_exists:false`, `task_id:"b" append_participants:{}`},
		{"delete if present", `task_id:"a" delete:true if_exists:true`, `task_id:"a" delete:true condition:{exists:true}`},
		{"set fields", `task_id:"c" set:{title:"study" description:"notes" participants:["sam"] priority:5 completed:true}`,
			`task_id:"c" set:{title:"study" description:"notes" participants:["sam"] priority:5 completed:true}`},
		{"append at input limit", `task_id:"alpha" append_participants:{participants:["a","b","c","d","e"]}`,
			`task_id:"alpha" append_participants:{participants:["a","b","c","d","e"]}`},
	}
	testWrite := func(t *testing.T, ops, mutations string) {
		t.Helper()
		var req pb.WriteRequest
		parseText(t, ops, &req)
		got, err := writeCommand(&req)
		if err != nil {
			t.Fatal(err)
		}
		checkCommand(t, got, "write {"+mutations+"}")
	}
	var batch, changes string
	for _, tc := range cases {
		op := "ops {" + tc.op + "}\n"
		m := "mutations {" + tc.mutation + "}\n"
		t.Run(tc.name, func(t *testing.T) { testWrite(t, op, m) })
		batch += op
		changes += m
	}
	t.Run("one ordered mixed command", func(t *testing.T) { testWrite(t, batch, changes) })
}

func TestInvalidWriteCommand(t *testing.T) {
	const six = `["1","2","3","4","5","6"]`
	for _, tc := range []struct{ name, op string }{
		{"missing ID", "set:{}"}, {"missing action", `task_id:"b"`},
		{"false delete", `task_id:"b" delete:false`},
		{"negative condition", `task_id:"b" delete:true if_version:-1`},
		{"conflicting conditions", `task_id:"b" set:{} if_version:0 if_exists:true`},
		{"explicit zero set priority", `task_id:"b" set:{priority:0}`},
		{"explicit zero patch priority", `task_id:"b" modify_fields:{priority:0}`},
		{"empty modify", `task_id:"b" modify_fields:{}`},
		{"too many on set", `task_id:"b" set:{participants:` + six + "}"},
		{"too many on modify", `task_id:"b" modify_fields:{participants:{participants:` + six + "}}"},
		{"too many on append", `task_id:"b" append_participants:{participants:` + six + "}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var req pb.WriteRequest
			parseText(t, `ops:{task_id:"a" delete:true} ops:{`+tc.op+"}", &req)
			if cmd, err := writeCommand(&req); status.Code(err) != codes.InvalidArgument || cmd != nil {
				t.Fatalf("command = %v, err = %v", cmd, err)
			}
		})
	}
	for _, req := range []*pb.WriteRequest{nil, {}, {Ops: []*pb.Op{nil}},
		{Ops: []*pb.Op{{TaskId: "a", Action: &pb.Op_Set{}}}},
		{Ops: []*pb.Op{{TaskId: "a", Action: &pb.Op_ModifyFields{}}}},
		{Ops: []*pb.Op{{TaskId: "a", Action: &pb.Op_AppendParticipants{}}}},
	} {
		if cmd, err := writeCommand(req); status.Code(err) != codes.InvalidArgument || cmd != nil {
			t.Errorf("request %v: command = %v, err = %v", req, cmd, err)
		}
	}
}

func TestReadResponses(t *testing.T) {
	for _, tc := range []struct {
		name, result string
		want         []string
	}{
		{"ordered entries", `entries:{task_id:"z" title:"last" version:2} entries:{task_id:"a" completed:true}`,
			[]string{`entry:{task_id:"z" title:"last" version:2}`, `entry:{task_id:"a" completed:true}`, "fin:true"}},
		{"IDs only", `entries:{task_id:"b"}`, []string{`entry:{task_id:"b"}`, "fin:true"}},
		{"empty", "", []string{"fin:true"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var result pb.Result
			parseText(t, tc.result, &result)
			got, err := readResponses(&result)
			if err != nil || len(got) != len(tc.want) {
				t.Fatalf("read responses = %v, err = %v", got, err)
			}
			for i, fields := range tc.want {
				var want pb.ReadResponse
				parseText(t, fields, &want)
				if !proto.Equal(got[i], &want) {
					t.Errorf("response %d = %v, want %v", i, got[i], &want)
				}
			}
		})
	}
}

func TestWriteResponse(t *testing.T) {
	var result pb.Result
	parseText(t, `changes:{entry:{task_id:"z" version:1} created:true}
		changes:{entry:{task_id:"z" version:2}} changes:{deleted:true} changes:{}`, &result)
	var want pb.WriteResponse
	parseText(t, `results:{entry:{task_id:"z" version:1} created:true}
		results:{entry:{task_id:"z" version:2}} results:{deleted:true} results:{}`, &want)
	got, err := writeResponse(&result)
	if err != nil || !proto.Equal(got, &want) {
		t.Fatalf("response = %v, err = %v, want %v", got, err, &want)
	}
}

func TestResultErrors(t *testing.T) {
	for _, tc := range []struct {
		code pb.Code
		want codes.Code
	}{
		{pb.Code_CODE_OK, codes.OK}, {pb.Code_CODE_NOT_FOUND, codes.NotFound},
		{pb.Code_CODE_FAILED_PRECONDITION, codes.FailedPrecondition},
		{pb.Code_CODE_INVALID_ARGUMENT, codes.InvalidArgument}, {pb.Code_CODE_OUT_OF_RANGE, codes.OutOfRange},
		{99, codes.Internal},
	} {
		t.Run(tc.want.String(), func(t *testing.T) {
			r := &pb.Result{Code: tc.code, Message: "detail from state machine",
				Entries: []*pb.Entry{{TaskId: "a"}}, Changes: []*pb.Change{{Created: true}}}
			err := resultError(r)
			if status.Code(err) != tc.want {
				t.Fatalf("resultError = %v", err)
			}
			if tc.want == codes.OK {
				return
			}
			rows, readErr := readResponses(r)
			out, writeErr := writeResponse(r)
			if rows != nil || out != nil {
				t.Fatalf("partial responses: %v, %v", rows, out)
			}
			for _, err := range []error{err, readErr, writeErr} {
				s := status.Convert(err)
				if s.Code() != tc.want || s.Message() != r.Message {
					t.Errorf("status = %v", s)
				}
			}
		})
	}
}

func TestConflictDetails(t *testing.T) {
	for _, tc := range []struct {
		name    string
		index   int32
		current *int64
	}{
		{"existing", 0, proto.Int64(3)}, {"missing", 2, nil}, {"present zero", 1, proto.Int64(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := &pb.Result{Code: pb.Code_CODE_FAILED_PRECONDITION, Message: "condition failed",
				Conflict: &pb.Conflict{TaskId: "a", Index: tc.index, CurrentVersion: tc.current}}
			out, err := writeResponse(r)
			s := status.Convert(err)
			if out != nil || s.Code() != codes.FailedPrecondition || s.Message() != r.Message || len(s.Details()) != 1 {
				t.Fatalf("response = %v, status = %v", out, s)
			}
			info, ok := s.Details()[0].(*errdetails.ErrorInfo)
			want := &errdetails.ErrorInfo{Reason: "CONDITION_FAILED", Domain: "stdl",
				Metadata: map[string]string{"task_id": "a", "index": strconv.Itoa(int(tc.index))}}
			if tc.current != nil {
				want.Metadata["current"] = strconv.FormatInt(*tc.current, 10)
			}
			if !ok || !proto.Equal(info, want) {
				t.Fatalf("detail = %v, want %v", info, want)
			}
			current := writecond.Current(err)
			if (current == nil) != (tc.current == nil) || (current != nil && *current != *tc.current) {
				t.Fatalf("REST conflict version = %v, want %v", current, tc.current)
			}
		})
	}
}

func TestMalformedResults(t *testing.T) {
	for _, result := range []*pb.Result{nil, {
		Entries: []*pb.Entry{{TaskId: "a"}, nil},
		Changes: []*pb.Change{{Deleted: true}, nil},
	}} {
		if rows, err := readResponses(result); rows != nil || status.Code(err) != codes.Internal {
			t.Errorf("read responses = %v, err = %v", rows, err)
		}
		if out, err := writeResponse(result); out != nil || status.Code(err) != codes.Internal {
			t.Errorf("write response = %v, err = %v", out, err)
		}
	}
}
