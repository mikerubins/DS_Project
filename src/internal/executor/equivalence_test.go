package executor

import (
	"math"
	"strings"
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/sm"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// Replay the inputs of internal/sm/sm_test.go. Execute supplies the expected
// results here, including ordered changes, failures and conflict details.
func TestSection7Sequences(t *testing.T) {
	initial := &pb.State{}
	if err := prototext.Unmarshal([]byte(`
		entries {key:"a" value:{task_id:"a" title:"Review" description:"notes" participants:["x","y"] priority:3 completed:true version:2}}
		entries {key:"b" value:{task_id:"b" participants:["y"] priority:3 version:4}}
		entries {key:"c" value:{task_id:"c" participants:["z"] priority:1 version:4}}
	`), initial); err != nil {
		t.Fatal(err)
	}
	read := func(q string) string { return "read {" + q + "}" }
	write := func(ops ...string) string {
		return "write {mutations {" + strings.Join(ops, "} mutations {") + "}}"
	}
	replay := func(name string, state *pb.State, steps ...string) {
		t.Run(name, func(t *testing.T) {
			ref := proto.CloneOf(state)
			e := New(proto.CloneOf(state))
			go e.Run(t.Context())
			for i, text := range steps {
				got := submit(t, e, cmd(t, text))
				want := sm.Execute(ref, cmd(t, text))
				if !proto.Equal(got, want) {
					t.Fatalf("step %d %q: got %v, want %v", i, text, got, want)
				}
				// Observe the entire state through the queue, including after
				// failures. The executor owns its copy throughout the sequence.
				got = submit(t, e, cmd(t, "read {}"))
				want = sm.Execute(ref, cmd(t, "read {}"))
				if !proto.Equal(got, want) {
					t.Fatalf("state after step %d %q: got %v, want %v", i, text, got, want)
				}
			}
		})
	}

	for _, q := range []string{
		"", `task_id:"b"`, `task_ids:{task_ids:["b","b","a","missing"]}`,
		`prefix:"c"`, `prefix:"none"`, `range:{from:"a" to:"c"}`, `range:{from:"b"}`, `range:{to:"b"}`,
		`participants:{participants:["x","y","x"]}`, "priorities:{priorities:[3,1,3]}",
		"completed:false", "completed:true", "task_ids:{}", "participants:{}", "priorities:{}",
		"sort:{field:FIELD_TASK_ID}", "sort:{field:FIELD_TASK_ID descending:true}",
		"sort:{field:FIELD_PRIORITY}", "sort:{field:FIELD_PRIORITY descending:true}",
		"sort:{field:FIELD_VERSION}", "sort:{field:FIELD_VERSION descending:true}",
		"completed:false sort:{field:FIELD_PRIORITY} limit:1 task_ids_only:true", `task_id:"a" task_ids_only:true`,
		`task_id:"missing"`,
	} {
		replay("read/"+q, initial, read(q))
	}

	for _, text := range []string{
		"", "write {}", "read {limit:-1}", "read {sort:{field:99}}",
		`read {task_id:""}`, `read {task_ids:{task_ids:[""]}}`, "read {priorities:{priorities:[6]}}",
		`read {range:{from:"a" to:"a"}}`, `read {range:{from:"b" to:"a"}}`,
		write("set:{}"), write(`task_id:"a"`),
	} {
		replay("invalid/"+text, initial, text)
	}
	// Go-only malformed inputs cannot be round-tripped through prototext.
	t.Run("malformed", func(t *testing.T) {
		e := New(proto.CloneOf(initial))
		go e.Run(t.Context())
		ref := proto.CloneOf(initial)
		steps := []*pb.Command{
			nil, {Kind: (*pb.Command_Read)(nil)}, {Kind: &pb.Command_Read{}}, {Kind: &pb.Command_Write{}},
			{Kind: &pb.Command_Read{Read: &pb.Read{Select: (*pb.Read_TaskIds)(nil)}}},
		}
		for _, m := range []*pb.Mutation{
			nil, {TaskId: "a", Change: (*pb.Mutation_Delete)(nil)}, {TaskId: "a", Change: &pb.Mutation_Set{}},
			{TaskId: "a", Change: &pb.Mutation_Delete{Delete: true}, Condition: &pb.Condition{Check: (*pb.Condition_Version)(nil)}},
		} {
			steps = append(steps, &pb.Command{Kind: &pb.Command_Write{Write: &pb.Write{Mutations: []*pb.Mutation{m}}}})
		}
		for i, c := range append(steps, cmd(t, "read {}")) {
			got := submit(t, e, c)
			if want := sm.Execute(ref, c); !proto.Equal(got, want) {
				t.Fatalf("step %d: got %v, want %v", i, got, want)
			}
		}
	})
	for _, op := range []string{
		`task_id:"n" set:{}`, `task_id:"a" set:{}`,
		`task_id:"n" set:{title:"T" description:"D" completed:true priority:1 participants:["p","p"]}`,
		`task_id:"a" modify_fields:{priority:5}`, `task_id:"a" modify_fields:{title:"" description:"" completed:false participants:{}}`,
		`task_id:"n" modify_fields:{title:"T"} condition:{version:0}`, `task_id:"n" append_participants:{participants:["p"]}`,
		`task_id:"b" append_participants:{}`, `task_id:"b" append_participants:{participants:["y","y","x","z"]}`,
		`task_id:"b" delete:true condition:{exists:true}`, `task_id:"n" delete:true`,
	} {
		replay("single/"+op, initial, write(op))
	}

	replay("ordered view", initial, write(
		`task_id:"a" set:{participants:["v"]} condition:{version:2}`,
		`task_id:"a" append_participants:{participants:["w"]} condition:{version:3}`,
		`task_id:"a" modify_fields:{completed:true} condition:{version:4}`,
		`task_id:"a" delete:true condition:{version:5}`, `task_id:"a" delete:true condition:{version:0}`,
		`task_id:"a" modify_fields:{priority:1} condition:{version:0}`, `task_id:"b" delete:true`),
		write(`task_id:"a" append_participants:{participants:["later"]}`))

	replay("determinism", initial,
		read("sort:{field:FIELD_VERSION descending:true}"),
		write(`task_id:"d" set:{priority:3} condition:{version:0}`),
		write(`task_id:"d" modify_fields:{title:"Review"} condition:{version:1}`),
		write(`task_id:"d" append_participants:{participants:["x"]} condition:{exists:true}`),
		write(`task_id:"d" modify_fields:{completed:true} condition:{version:3}`,
			`task_id:"b" append_participants:{participants:["z"]} condition:{version:4}`),
		write(`task_id:"d" set:{}`, `task_id:"d" delete:true condition:{version:4}`),
		write(`task_id:"d" delete:true condition:{version:4}`),
		read("sort:{field:FIELD_PRIORITY} task_ids_only:true"))

	replay("participants", initial, read(`task_id:"a"`), write(
		`task_id:"a" set:{participants:["set"]}`, `task_id:"a" modify_fields:{participants:{participants:["replace"]}}`,
		`task_id:"a" append_participants:{participants:["append"]}`))

	full := proto.CloneOf(initial)
	full.Entries["c"].Version = math.MaxInt64
	for _, last := range []string{
		`task_id:"a" set:{} condition:{version:2}`, `task_id:"a" delete:true condition:{version:0}`,
		`task_id:"b" set:{} condition:{exists:true}`, `task_id:"b" delete:true condition:{version:4}`,
		`task_id:"c" set:{}`, `task_id:"a" set:{} condition:{}`, `task_id:"a" set:{} condition:{exists:false}`,
		`task_id:"a" set:{} condition:{version:-1}`, `task_id:"a" set:{priority:0}`,
		`task_id:"a" modify_fields:{priority:6}`, `task_id:"a" modify_fields:{}`, `task_id:"a" delete:false`,
		`task_id:"a" append_participants:{participants:["p","q","r","s"]}`,
		`task_id:"a" modify_fields:{participants:{participants:["1","2","3","4","5","6"]}}`,
		`task_id:"a" set:{participants:["1","2","3","4","5","6"]}`,
	} {
		replay("rollback/"+last, full, write(`task_id:"a" append_participants:{}`, `task_id:"b" delete:true`, last))
	}
	replay("nil map", &pb.State{}, write(`task_id:"a" set:{}`, `task_id:"b" delete:false`),
		write(`task_id:"b" delete:true`), write(`task_id:"b" set:{}`))

	boundary := proto.CloneOf(initial)
	boundary.Entries["a"].Version = math.MaxInt64 - 1
	replay("overflow", boundary, write(`task_id:"a" set:{}`, `task_id:"a" append_participants:{}`))
	boundary.Entries["a"].Version = math.MaxInt64
	replay("recreate at maximum", boundary, write(`task_id:"a" delete:true`,
		`task_id:"a" set:{} condition:{version:0}`, `task_id:"a" append_participants:{} condition:{version:1}`))
}
