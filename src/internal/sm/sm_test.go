package sm

import (
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

func parse[M proto.Message](t *testing.T, text string, m M) M {
	t.Helper()
	if err := prototext.Unmarshal([]byte(text), m); err != nil {
		t.Fatal(err)
	}
	return m
}

func fixture(t *testing.T) *pb.State {
	t.Helper()
	return parse(t, `
		entries {key:"a" value:{task_id:"a" title:"Review" description:"notes" participants:["x","y"] priority:3 completed:true version:2}}
		entries {key:"b" value:{task_id:"b" participants:["y"] priority:3 version:4}}
		entries {key:"c" value:{task_id:"c" participants:["z"] priority:1 version:4}}
	`, &pb.State{})
}

func equal(t *testing.T, got, want proto.Message) {
	t.Helper()
	if !proto.Equal(got, want) {
		t.Fatalf("got %v\nwant %v", got, want)
	}
}

func TestRead(t *testing.T) {
	for _, tc := range []struct{ q, ids string }{
		{"", "a b c"}, {`task_id:"b"`, "b"}, {`task_ids:{task_ids:["b","b","a","missing"]}`, "a b"},
		{`prefix:"c"`, "c"}, {`prefix:"none"`, ""}, {`range:{from:"a" to:"c"}`, "a b"},
		{`range:{from:"b"}`, "b c"}, {`range:{to:"b"}`, "a"},
		{`participants:{participants:["x","y","x"]}`, "a b"}, {"priorities:{priorities:[3,1,3]}", "a b c"},
		{"completed:false", "b c"}, {"completed:true", "a"},
		{"task_ids:{}", ""}, {"participants:{}", ""}, {"priorities:{}", ""},
		{"sort:{field:FIELD_TASK_ID}", "a b c"}, {"sort:{field:FIELD_TASK_ID descending:true}", "c b a"},
		{"sort:{field:FIELD_PRIORITY}", "c a b"}, {"sort:{field:FIELD_PRIORITY descending:true}", "a b c"},
		{"sort:{field:FIELD_VERSION}", "a b c"}, {"sort:{field:FIELD_VERSION descending:true}", "b c a"},
		{`completed:false sort:{field:FIELD_PRIORITY} limit:1 task_ids_only:true`, "c"},
		{`task_id:"a" task_ids_only:true`, "a"},
	} {
		t.Run(tc.q, func(t *testing.T) {
			s := fixture(t)
			before := proto.CloneOf(s)
			cmd := parse(t, "read {"+tc.q+"}", &pb.Command{})
			want := &pb.Result{}
			for _, id := range strings.Fields(tc.ids) {
				e := before.Entries[id]
				if cmd.GetRead().TaskIdsOnly {
					e = &pb.Entry{TaskId: id}
				}
				want.Entries = append(want.Entries, e)
			}
			equal(t, Execute(s, cmd), want)
			equal(t, s, before)
		})
	}
}

func TestInvalidCommands(t *testing.T) {
	for _, text := range []string{"", "write {}", "read {limit:-1}", "read {sort:{field:99}}",
		`read {task_id:""}`, `read {task_ids:{task_ids:[""]}}`, "read {priorities:{priorities:[6]}}",
		`read {range:{from:"a" to:"a"}}`, `read {range:{from:"b" to:"a"}}`,
		`write {mutations:{set:{}}}`, `write {mutations:{task_id:"a"}}`,
	} {
		s := fixture(t)
		r := Execute(s, parse(t, text, &pb.Command{}))
		if r.Code != pb.Code_CODE_INVALID_ARGUMENT {
			t.Errorf("%q: %v", text, r)
		}
		equal(t, s, fixture(t))
	}
	if r := Execute(fixture(t), nil); r.Code != pb.Code_CODE_INVALID_ARGUMENT {
		t.Fatal(r)
	}
	if r := Execute(fixture(t), parse(t, `read {task_id:"missing"}`, &pb.Command{})); r.Code != pb.Code_CODE_NOT_FOUND || len(r.Entries) != 0 {
		t.Fatal(r)
	}
}

func batch(t *testing.T, ops ...string) *pb.Command {
	t.Helper()
	return parse(t, "write {mutations {"+strings.Join(ops, "} mutations {")+"}}", &pb.Command{})
}

func TestSingleMutation(t *testing.T) {
	for _, tc := range []struct {
		name, id, action, entry string
		created, deleted        bool
	}{
		{"create defaults", "n", "set:{}", `task_id:"n" priority:5 version:1`, true, false},
		{"replace with defaults", "a", "set:{}", `task_id:"a" priority:5 version:3`, false, false},
		{"set all", "n", `set:{title:"T" description:"D" completed:true priority:1 participants:["p","p"]}`,
			`task_id:"n" title:"T" description:"D" completed:true priority:1 participants:["p","p"] version:1`, true, false},
		{"modify one property", "a", "modify_fields:{priority:5}", `task_id:"a" title:"Review" description:"notes" completed:true participants:["x","y"] priority:5 version:3`, false, false},
		{"clear properties", "a", `modify_fields:{title:"" description:"" completed:false participants:{}}`, `task_id:"a" priority:3 version:3`, false, false},
		{"modify missing", "n", `modify_fields:{title:"T"} condition:{version:0}`, `task_id:"n" priority:5 title:"T" version:1`, true, false},
		{"append missing", "n", `append_participants:{participants:["p"]}`, `task_id:"n" priority:5 participants:["p"] version:1`, true, false},
		{"empty append", "b", "append_participants:{}", `task_id:"b" priority:3 participants:["y"] version:5`, false, false},
		{"append to five", "b", `append_participants:{participants:["y","y","x","z"]}`, `task_id:"b" priority:3 participants:["y","y","y","x","z"] version:5`, false, false},
		{"delete existing", "b", "delete:true condition:{exists:true}", "", false, true},
		{"delete missing", "n", "delete:true", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := fixture(t)
			wantState := proto.CloneOf(s)
			change := &pb.Change{Created: tc.created, Deleted: tc.deleted}
			if tc.entry != "" {
				change.Entry = parse(t, tc.entry, &pb.Entry{})
				wantState.Entries[tc.id] = change.Entry
			} else {
				delete(wantState.Entries, tc.id)
			}
			cmd := batch(t, `task_id:"`+tc.id+`" `+tc.action)
			before := proto.CloneOf(cmd)
			equal(t, Execute(s, cmd), &pb.Result{Changes: []*pb.Change{change}})
			equal(t, s, wantState)
			equal(t, cmd, before)
		})
	}
}

func TestOrderedView(t *testing.T) {
	cmd := batch(t,
		`task_id:"a" set:{participants:["v"]} condition:{version:2}`,
		`task_id:"a" append_participants:{participants:["w"]} condition:{version:3}`,
		`task_id:"a" modify_fields:{completed:true} condition:{version:4}`,
		`task_id:"a" delete:true condition:{version:5}`,
		`task_id:"a" delete:true condition:{version:0}`,
		`task_id:"a" modify_fields:{priority:1} condition:{version:0}`,
		`task_id:"b" delete:true`)
	want := parse(t, `
		changes:{entry:{task_id:"a" version:3 priority:5 participants:["v"]}}
		changes:{entry:{task_id:"a" version:4 priority:5 participants:["v","w"]}}
		changes:{entry:{task_id:"a" version:5 priority:5 completed:true participants:["v","w"]}}
		changes:{deleted:true} changes:{} changes:{created:true entry:{task_id:"a" priority:1 version:1}} changes:{deleted:true}
	`, &pb.Result{})
	before := proto.CloneOf(cmd)
	wantState := fixture(t)
	delete(wantState.Entries, "b")
	wantState.Entries["a"] = want.Changes[5].Entry
	for range 10 {
		s := fixture(t)
		r := Execute(s, cmd)
		equal(t, r, want)
		equal(t, s, wantState)
		equal(t, cmd, before)
		Execute(s, batch(t, `task_id:"a" append_participants:{participants:["later"]}`))
		equal(t, r, want)
	}
}

func TestDeterminism(t *testing.T) {
	left, right := fixture(t), fixture(t)
	equal(t, left, right)
	const ok = pb.Code_CODE_OK
	steps := []struct {
		name string
		cmd  *pb.Command
		code pb.Code
	}{
		{"read version ties", parse(t, `read {sort:{field:FIELD_VERSION descending:true}}`, &pb.Command{}), ok},
		{"create", batch(t, `task_id:"d" set:{priority:3} condition:{version:0}`), ok},
		{"modify", batch(t, `task_id:"d" modify_fields:{title:"Review"} condition:{version:1}`), ok},
		{"append", batch(t, `task_id:"d" append_participants:{participants:["x"]} condition:{exists:true}`), ok},
		{"commit batch", batch(t,
			`task_id:"d" modify_fields:{completed:true} condition:{version:3}`,
			`task_id:"b" append_participants:{participants:["z"]} condition:{version:4}`), ok},
		{"roll back batch", batch(t,
			`task_id:"d" set:{}`,
			`task_id:"d" delete:true condition:{version:4}`), pb.Code_CODE_FAILED_PRECONDITION},
		{"delete after rollback", batch(t, `task_id:"d" delete:true condition:{version:4}`), ok},
		{"read priority ties", parse(t, `read {sort:{field:FIELD_PRIORITY} task_ids_only:true}`, &pb.Command{}), ok},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			leftCmd, rightCmd := proto.CloneOf(step.cmd), proto.CloneOf(step.cmd)
			leftResult, rightResult := Execute(left, leftCmd), Execute(right, rightCmd)
			equal(t, leftResult, rightResult)
			equal(t, left, right)
			equal(t, leftCmd, step.cmd)
			equal(t, rightCmd, step.cmd)
			if leftResult.Code != step.code {
				t.Fatalf("got %v, want %v", leftResult, step.code)
			}
		})
	}
}

func TestRollback(t *testing.T) {
	for _, tc := range []struct {
		last     string
		code     pb.Code
		conflict string
	}{
		{`task_id:"a" set:{} condition:{version:2}`, pb.Code_CODE_FAILED_PRECONDITION, `task_id:"a" index:2 current_version:3`},
		{`task_id:"a" delete:true condition:{version:0}`, pb.Code_CODE_FAILED_PRECONDITION, `task_id:"a" index:2 current_version:3`},
		{`task_id:"b" set:{} condition:{exists:true}`, pb.Code_CODE_FAILED_PRECONDITION, `task_id:"b" index:2`},
		{`task_id:"b" delete:true condition:{version:4}`, pb.Code_CODE_FAILED_PRECONDITION, `task_id:"b" index:2`},
		{`task_id:"c" set:{}`, pb.Code_CODE_OUT_OF_RANGE, ""},
		{`task_id:"a" set:{} condition:{}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" set:{} condition:{exists:false}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" set:{} condition:{version:-1}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" set:{priority:0}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" modify_fields:{priority:6}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" modify_fields:{}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" delete:false`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" append_participants:{participants:["p","q","r","s"]}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" modify_fields:{participants:{participants:["1","2","3","4","5","6"]}}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
		{`task_id:"a" set:{participants:["1","2","3","4","5","6"]}`, pb.Code_CODE_INVALID_ARGUMENT, ""},
	} {
		t.Run(tc.last, func(t *testing.T) {
			s := fixture(t)
			s.Entries["c"].Version = math.MaxInt64
			before := proto.CloneOf(s)
			cmd := batch(t, `task_id:"a" append_participants:{}`, `task_id:"b" delete:true`, tc.last)
			orig := proto.CloneOf(cmd)
			r := Execute(s, cmd)
			if r.Code != tc.code || r.Message == "" || len(r.Changes) != 0 {
				t.Fatal(r)
			}
			var want *pb.Conflict
			if tc.conflict != "" {
				want = parse(t, tc.conflict, &pb.Conflict{})
			}
			equal(t, r.Conflict, want)
			equal(t, s, before)
			equal(t, cmd, orig)
			equal(t, Execute(proto.CloneOf(before), cmd), r)
		})
	}
	s := &pb.State{}
	r := Execute(s, batch(t, `task_id:"a" set:{}`, `task_id:"b" delete:false`))
	if r.Code != pb.Code_CODE_INVALID_ARGUMENT || len(r.Changes) != 0 || s.Entries != nil {
		t.Fatal(s, r)
	}
	if r := Execute(s, batch(t, `task_id:"b" delete:true`)); r.Code != pb.Code_CODE_OK || s.Entries != nil {
		t.Fatal(s, r)
	}
	if r := Execute(s, batch(t, `task_id:"b" set:{}`)); r.Code != pb.Code_CODE_OK || s.Entries["b"].Version != 1 {
		t.Fatal(s, r)
	}
}

func TestParticipantOwnership(t *testing.T) {
	s := fixture(t)
	read := Execute(s, parse(t, `read {task_id:"a"}`, &pb.Command{}))
	original := proto.CloneOf(read)
	cmd := batch(t, `task_id:"a" set:{participants:["set"]}`,
		`task_id:"a" modify_fields:{participants:{participants:["replace"]}}`, `task_id:"a" append_participants:{participants:["append"]}`)
	wantCmd := proto.CloneOf(cmd)
	result := Execute(s, cmd)
	if result.Code != pb.Code_CODE_OK {
		t.Fatal(result)
	}
	equal(t, cmd, wantCmd)
	ops := cmd.GetWrite().Mutations
	ops[0].GetSet().Participants[0] = "changed"
	ops[1].GetModifyFields().Participants.Participants[0] = "changed"
	ops[2].GetAppendParticipants().Participants[0] = "changed"
	for i, names := range [][]string{{"set"}, {"replace"}, {"replace", "append"}} {
		if !slices.Equal(result.Changes[i].Entry.Participants, names) {
			t.Fatal(result)
		}
	}
	if !slices.Equal(s.Entries["a"].Participants, []string{"replace", "append"}) {
		t.Fatal(s)
	}
	equal(t, read, original)
}

func TestSnapshots(t *testing.T) {
	data, err := os.ReadFile("../../etc/sample-snapshot.txtpb")
	if err != nil {
		t.Fatal(err)
	}
	sample := parse(t, string(data), &pb.Snapshot{})
	want := proto.CloneOf(sample)
	live, position := Restore(sample)
	equal(t, live, want.State)
	if position != want.Applied {
		t.Fatal(position)
	}
	snap := TakeSnapshot(live, 17)
	live.Entries["alpha"].Participants[0] = "changed"
	delete(live.Entries, "beta")
	equal(t, sample, want)
	equal(t, snap.State, want.State)
	restored, position := Restore(snap)
	if position != 17 {
		t.Fatal(position)
	}
	equal(t, restored, want.State)
	restored.Entries["alpha"].Title = "changed"
	restored.Entries["alpha"].Participants[0] = "changed"
	equal(t, snap.State, want.State)
	for _, empty := range []*pb.Snapshot{nil, {}, TakeSnapshot(nil, 0), TakeSnapshot(&pb.State{}, 0)} {
		s, pos := Restore(empty)
		if s == nil || s.Entries == nil || len(s.Entries) != 0 || pos != 0 {
			t.Fatal(s, pos)
		}
	}
}

func TestMalformedPayloads(t *testing.T) {
	for _, c := range []*pb.Command{
		{Kind: (*pb.Command_Read)(nil)}, {Kind: &pb.Command_Read{}}, {Kind: &pb.Command_Write{}},
		{Kind: &pb.Command_Read{Read: &pb.Read{Select: (*pb.Read_TaskIds)(nil)}}},
	} {
		if r := Execute(NewState(), c); r.Code != pb.Code_CODE_INVALID_ARGUMENT {
			t.Fatal(r)
		}
	}
	for _, m := range []*pb.Mutation{
		nil, {TaskId: "a", Change: (*pb.Mutation_Delete)(nil)}, {TaskId: "a", Change: &pb.Mutation_Set{}},
		{TaskId: "a", Change: &pb.Mutation_Delete{Delete: true}, Condition: &pb.Condition{Check: (*pb.Condition_Version)(nil)}},
	} {
		s := fixture(t)
		c := &pb.Command{Kind: &pb.Command_Write{Write: &pb.Write{Mutations: []*pb.Mutation{m}}}}
		if r := Execute(s, c); r.Code != pb.Code_CODE_INVALID_ARGUMENT {
			t.Fatal(r)
		}
		equal(t, s, fixture(t))
	}
}

func TestOverflowWithinBatch(t *testing.T) {
	s := fixture(t)
	s.Entries["a"].Version = math.MaxInt64 - 1
	before := proto.CloneOf(s)
	r := Execute(s, batch(t, `task_id:"a" set:{}`, `task_id:"a" append_participants:{}`))
	if r.Code != pb.Code_CODE_OUT_OF_RANGE || len(r.Changes) != 0 {
		t.Fatal(r)
	}
	equal(t, s, before)
	s.Entries["a"].Version = math.MaxInt64
	r = Execute(s, batch(t, `task_id:"a" delete:true`, `task_id:"a" set:{} condition:{version:0}`, `task_id:"a" append_participants:{} condition:{version:1}`))
	if r.Code != pb.Code_CODE_OK || !r.Changes[0].Deleted || !r.Changes[1].Created || r.Changes[2].Entry.Version != 2 {
		t.Fatal(r)
	}
}
