// Package sm executes deterministic To-Do List commands. Published entries are
// immutable: results can share them, and every subsequent write replaces them.
package sm

import (
	"cmp"
	"fmt"
	"math"
	"slices"
	"strings"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/mutation"
	"google.golang.org/protobuf/proto"
)

func NewState() *pb.State { return &pb.State{Entries: make(map[string]*pb.Entry)} }

// Execute applies one command. A failure leaves s untouched.
func Execute(s *pb.State, c *pb.Command) *pb.Result {
	if s == nil {
		return invalid("state is required")
	}
	switch k := c.GetKind().(type) {
	case *pb.Command_Read:
		if k != nil && k.Read != nil {
			return read(s, k.Read)
		}
	case *pb.Command_Write:
		if k != nil && k.Write != nil {
			return write(s, k.Write.Mutations)
		}
	}
	return invalid("command requires a read or write")
}

// TakeSnapshot copies the live state at the supplied command position.
func TakeSnapshot(s *pb.State, applied int64) *pb.Snapshot {
	return &pb.Snapshot{State: proto.CloneOf(s), Applied: applied}
}

// Restore returns an independent state. A missing snapshot starts an empty state.
func Restore(snap *pb.Snapshot) (*pb.State, int64) {
	s := proto.CloneOf(snap.GetState())
	if s == nil {
		s = NewState()
	} else if s.Entries == nil {
		s.Entries = make(map[string]*pb.Entry)
	}
	return s, snap.GetApplied()
}

func invalid(message string) *pb.Result {
	return &pb.Result{Code: pb.Code_CODE_INVALID_ARGUMENT, Message: message}
}

func read(s *pb.State, q *pb.Read) *pb.Result {
	if q.Limit < 0 {
		return invalid("limit cannot be negative")
	}
	switch q.Sort.GetField() {
	case pb.SortOrder_FIELD_TASK_ID, pb.SortOrder_FIELD_VERSION, pb.SortOrder_FIELD_PRIORITY:
	default:
		return invalid("invalid sort field")
	}
	// Direct callers can supply a typed nil oneof wrapper.
	switch q.Select {
	case (*pb.Read_TaskId)(nil), (*pb.Read_TaskIds)(nil), (*pb.Read_Prefix)(nil),
		(*pb.Read_Range)(nil), (*pb.Read_Participants)(nil), (*pb.Read_Priorities)(nil), (*pb.Read_Completed)(nil):
		return invalid("invalid read selector")
	}
	if slices.Contains(q.GetTaskIds().GetTaskIds(), "") {
		return invalid("task-id cannot be empty")
	}
	for _, priority := range q.GetPriorities().GetPriorities() {
		if priority < 1 || priority > 5 {
			return invalid("priority must be between 1 and 5")
		}
	}
	r := q.GetRange()
	if r.GetTo() != "" && r.GetFrom() >= r.GetTo() {
		return invalid("range from must be less than range to")
	}

	var entries []*pb.Entry
	if single, ok := q.Select.(*pb.Read_TaskId); ok {
		if single.TaskId == "" {
			return invalid("task-id is required")
		}
		e := s.Entries[single.TaskId]
		if e == nil {
			return &pb.Result{Code: pb.Code_CODE_NOT_FOUND, Message: fmt.Sprintf("task-id %q not found", single.TaskId)}
		}
		entries = append(entries, e)
	} else {
		for _, e := range s.Entries {
			if matches(e, q) {
				entries = append(entries, e)
			}
		}
	}

	slices.SortFunc(entries, func(a, b *pb.Entry) int {
		order := strings.Compare(a.TaskId, b.TaskId)
		switch q.Sort.GetField() {
		case pb.SortOrder_FIELD_PRIORITY:
			order = cmp.Compare(a.Priority, b.Priority)
		case pb.SortOrder_FIELD_VERSION:
			order = cmp.Compare(a.Version, b.Version)
		}
		if q.Sort.GetDescending() {
			order = -order
		}
		return cmp.Or(order, strings.Compare(a.TaskId, b.TaskId))
	})
	if n := int(q.Limit); n > 0 && n < len(entries) {
		entries = entries[:n]
	}
	if q.TaskIdsOnly {
		for i, e := range entries {
			entries[i] = &pb.Entry{TaskId: e.TaskId}
		}
	}
	return &pb.Result{Entries: entries}
}

func matches(e *pb.Entry, q *pb.Read) bool {
	switch sel := q.Select.(type) {
	case nil:
		return true
	case *pb.Read_TaskIds:
		return slices.Contains(sel.TaskIds.GetTaskIds(), e.TaskId)
	case *pb.Read_Prefix:
		return strings.HasPrefix(e.TaskId, sel.Prefix)
	case *pb.Read_Range:
		from, to := sel.Range.GetFrom(), sel.Range.GetTo()
		return e.TaskId >= from && (to == "" || e.TaskId < to)
	case *pb.Read_Completed:
		return e.Completed == sel.Completed
	case *pb.Read_Priorities:
		return slices.Contains(sel.Priorities.GetPriorities(), e.Priority)
	case *pb.Read_Participants:
		for _, name := range sel.Participants.GetParticipants() {
			if slices.Contains(e.Participants, name) {
				return true
			}
		}
	}
	return false
}

type view struct {
	state   *pb.State
	changes map[string]*pb.Entry // A present nil masks an earlier entry.
}

func (v *view) get(id string) *pb.Entry {
	if entry, changed := v.changes[id]; changed {
		return entry
	}
	return v.state.Entries[id]
}

func (v *view) commit() {
	for id, entry := range v.changes {
		if entry == nil {
			delete(v.state.Entries, id)
			continue
		}
		if v.state.Entries == nil {
			v.state.Entries = make(map[string]*pb.Entry)
		}
		v.state.Entries[id] = entry
	}
}

func write(s *pb.State, ms []*pb.Mutation) *pb.Result {
	if len(ms) == 0 {
		return invalid("at least one mutation is required")
	}
	v := view{s, make(map[string]*pb.Entry)}
	res := &pb.Result{}
	for i, m := range ms {
		if err := validateMutation(m); err != nil {
			return invalid(fmt.Sprintf("operation %d: task-id %q: %v", i, m.GetTaskId(), err))
		}
		old := v.get(m.TaskId)
		if failure := checkCondition(i, m, old); failure != nil {
			return failure
		}
		if m.GetDelete() {
			if old != nil {
				v.changes[m.TaskId] = nil
			}
			res.Changes = append(res.Changes, &pb.Change{Deleted: old != nil})
			continue
		}
		e, err := updatedEntry(m, old)
		if err != nil {
			return invalid(fmt.Sprintf("operation %d: task-id %q: %v", i, m.TaskId, err))
		}
		if old.GetVersion() == math.MaxInt64 {
			return &pb.Result{Code: pb.Code_CODE_OUT_OF_RANGE, Message: "task version exhausted"}
		}
		e.Version = old.GetVersion() + 1
		v.changes[m.TaskId] = e
		res.Changes = append(res.Changes, &pb.Change{Entry: e, Created: old == nil})
	}
	v.commit()
	return res
}

func validateMutation(m *pb.Mutation) error {
	if m.GetTaskId() == "" {
		return fmt.Errorf("task-id is required")
	}
	switch m.Change {
	case (*pb.Mutation_Set)(nil), (*pb.Mutation_ModifyFields)(nil), (*pb.Mutation_AppendParticipants)(nil), (*pb.Mutation_Delete)(nil):
		return fmt.Errorf("mutation requires a change")
	}
	switch a := m.Change.(type) {
	case *pb.Mutation_Set:
		return mutation.ValidateSet(a.Set)
	case *pb.Mutation_ModifyFields:
		return mutation.ValidateModify(a.ModifyFields)
	case *pb.Mutation_AppendParticipants:
		return mutation.ValidateAppend(a.AppendParticipants)
	case *pb.Mutation_Delete:
		if !a.Delete {
			return fmt.Errorf("delete must be true")
		}
		return nil
	default:
		return fmt.Errorf("mutation requires a change")
	}
}

func checkCondition(i int, m *pb.Mutation, old *pb.Entry) *pb.Result {
	if m.Condition == nil {
		return nil
	}
	var expected string
	switch c := m.Condition.Check.(type) {
	case *pb.Condition_Version:
		if c == nil || c.Version < 0 {
			return invalid("condition version cannot be negative")
		}
		if (c.Version == 0 && old == nil) || (c.Version > 0 && old != nil && old.Version == c.Version) {
			return nil
		}
		expected = fmt.Sprintf("ifVersion=%d", c.Version)
	case *pb.Condition_Exists:
		if c == nil || !c.Exists {
			return invalid("exists condition must be true")
		}
		if old != nil {
			return nil
		}
		expected = "ifExists=true"
	default:
		return invalid("condition requires a version or existence check")
	}
	conflict := &pb.Conflict{TaskId: m.TaskId, Index: int32(i)}
	actual := "task is absent"
	if old != nil {
		conflict.CurrentVersion = proto.Int64(old.Version)
		actual = fmt.Sprintf("current version is %d", old.Version)
	}
	return &pb.Result{Code: pb.Code_CODE_FAILED_PRECONDITION, Conflict: conflict,
		Message: fmt.Sprintf("operation %d: task-id %q: %s failed (%s)", i, m.TaskId, expected, actual)}
}

// updatedEntry owns all mutable storage in its result, including participants.
func updatedEntry(m *pb.Mutation, old *pb.Entry) (*pb.Entry, error) {
	if p := m.GetSet(); p != nil {
		priority := mutation.DefaultPriority
		if p.Priority != nil {
			priority = *p.Priority
		}
		return &pb.Entry{TaskId: m.TaskId, Title: p.Title, Description: p.Description, Priority: priority,
			Participants: slices.Clone(p.Participants), Completed: p.Completed}, nil
	}
	e := proto.CloneOf(old)
	if e == nil {
		e = &pb.Entry{TaskId: m.TaskId, Priority: mutation.DefaultPriority}
	}
	if p := m.GetModifyFields(); p != nil {
		mutation.ApplyModify(e, p)
		return e, nil
	}
	return e, mutation.ApplyAppend(e, m.GetAppendParticipants())
}
