// Package grpcsvc implements the simple to-do list gRPC service.
package grpcsvc

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mikerubins/DS_Project/stdl/internal/mutation"
	"github.com/mikerubins/DS_Project/stdl/internal/writecond"

	stdlv1 "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
)

type Server struct {
	stdlv1.UnimplementedSTDListServer
	NodeID string // Identifies the node in dummy/logging responses.
}

func New(nodeID string) *Server {
	return &Server{NodeID: nodeID}
}

// dummyTaskIDs is the fixed task set returned by the Part I service.
var dummyTaskIDs = []string{"alpha", "beta", "gamma"}

const defaultPriority int32 = 5

const dummyVersion int64 = 1

// dummyEntry returns the fixed entry for a known task. It also acts as
// the existence check for Read, Write, and Delete operations.
func dummyEntry(taskID string) *stdlv1.Entry {
	switch taskID {
	case "alpha":
		return &stdlv1.Entry{
			TaskId: taskID,
			Title:  "Alpha", Description: "dummy alpha task",
			Participants: []string{"alice", "bob"}, Priority: 1,
			Completed: false, Version: dummyVersion,
		}
	case "beta":
		return &stdlv1.Entry{
			TaskId: taskID,
			Title:  "Beta", Description: "dummy beta task",
			Participants: []string{"bob"}, Priority: 3,
			Completed: true, Version: dummyVersion,
		}
	case "gamma":
		return &stdlv1.Entry{
			TaskId: taskID,
			Title:  "Gamma", Description: "dummy gamma task",
			Participants: []string{"carol"}, Priority: 5,
			Completed: false, Version: dummyVersion,
		}
	default:
		return nil
	}
}

func dummyDescription(description, nodeID string) string {
	if description == "" {
		return fmt.Sprintf("dummy response from %s", nodeID)
	}
	return fmt.Sprintf("%s (dummy from %s)", description, nodeID)
}

func dummyEntryForNode(entry *stdlv1.Entry, nodeID string) *stdlv1.Entry {
	if entry != nil {
		entry.Description = dummyDescription(entry.GetDescription(), nodeID)
	}
	return entry
}

func dummyEntryList(taskIDs []string, tasksOnly bool, nodeID string) []*stdlv1.Entry {
	entries := make([]*stdlv1.Entry, 0, len(taskIDs))
	for _, taskID := range taskIDs {
		entry := dummyEntry(taskID)
		if entry == nil {
			continue
		}
		if tasksOnly {
			entry = &stdlv1.Entry{TaskId: taskID}
		} else {
			entry = dummyEntryForNode(entry, nodeID)
		}
		entries = append(entries, entry)
	}
	return entries
}

// Read is a server-streaming RPC. For Part I it filters and sorts dummy entries.
func (s *Server) Read(req *stdlv1.ReadRequest, stream stdlv1.STDList_ReadServer) error {
	if err := validateReadRequest(req); err != nil {
		return err
	}
	r := req.GetRange()
	var taskIDs []string
	if single, ok := req.Select.(*stdlv1.ReadRequest_TaskId); ok {
		if dummyEntry(single.TaskId) == nil {
			return status.Errorf(codes.NotFound, "task-id %q not found", single.TaskId)
		}
		taskIDs = []string{single.TaskId}
	} else {
		for _, taskID := range dummyTaskIDs {
			body := dummyEntry(taskID)
			switch sel := req.Select.(type) {
			case *stdlv1.ReadRequest_TaskIds:
				if !slices.Contains(sel.TaskIds.GetTaskIds(), taskID) {
					continue
				}
			case *stdlv1.ReadRequest_Participants:
				if !containsParticipant(body.Participants, sel.Participants.GetParticipants()) {
					continue
				}
			case *stdlv1.ReadRequest_Priorities:
				if !slices.Contains(sel.Priorities.GetPriorities(), body.Priority) {
					continue
				}
			case *stdlv1.ReadRequest_Completed:
				if body.Completed != sel.Completed {
					continue
				}
			case *stdlv1.ReadRequest_Prefix:
				if !strings.HasPrefix(taskID, sel.Prefix) {
					continue
				}
			case *stdlv1.ReadRequest_Range:
				if taskID < r.GetFrom() || (r.GetTo() != "" && taskID >= r.GetTo()) {
					continue
				}
			}
			taskIDs = append(taskIDs, taskID)
		}
	}
	sortTaskIDs(taskIDs, req.Sort)
	if n := int(req.Limit); n > 0 && n < len(taskIDs) {
		taskIDs = taskIDs[:n]
	}
	for _, entry := range dummyEntryList(taskIDs, req.TasksOnly, s.NodeID) {
		if err := stream.Send(&stdlv1.ReadResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return stream.Send(&stdlv1.ReadResponse{Fin: true})
}

func validateReadRequest(req *stdlv1.ReadRequest) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "read request is required")
	}

	if slices.Contains(req.GetTaskIds().GetTaskIds(), "") {
		return status.Error(codes.InvalidArgument, "task-id cannot be empty")
	}
	if _, ok := stdlv1.SortOrder_Field_name[int32(req.GetSort().GetField())]; !ok {
		return status.Errorf(codes.InvalidArgument, "invalid sort field %d", req.Sort.Field)
	}
	if req.Limit < 0 {
		return status.Error(codes.InvalidArgument, "limit cannot be negative")
	}
	for _, priority := range req.GetPriorities().GetPriorities() {
		if priority < 1 || priority > 5 {
			return status.Errorf(codes.InvalidArgument, "priority %d must be between 1 and 5", priority)
		}
	}
	r := req.GetRange()
	if r.GetFrom() != "" && r.GetTo() != "" && r.GetFrom() >= r.GetTo() {
		return status.Error(codes.InvalidArgument, "range from must be less than range to")
	}
	if single, ok := req.Select.(*stdlv1.ReadRequest_TaskId); ok && single.TaskId == "" {
		return status.Error(codes.InvalidArgument, "task-id is required")
	}
	return nil
}

func containsParticipant(have, wanted []string) bool {
	for _, participant := range wanted {
		for _, candidate := range have {
			if candidate == participant {
				return true
			}
		}
	}
	return false
}

func sortTaskIDs(taskIDs []string, order *stdlv1.SortOrder) {
	sort.Slice(taskIDs, func(i, j int) bool {
		left, right := dummyEntry(taskIDs[i]), dummyEntry(taskIDs[j])
		if order == nil {
			return taskIDs[i] < taskIDs[j]
		}

		switch order.GetField() {
		case stdlv1.SortOrder_FIELD_TASK_ID:
			if taskIDs[i] != taskIDs[j] {
				if order.GetDescending() {
					return taskIDs[i] > taskIDs[j]
				}
				return taskIDs[i] < taskIDs[j]
			}
		case stdlv1.SortOrder_FIELD_VERSION:
			if left.GetVersion() != right.GetVersion() {
				if order.GetDescending() {
					return left.GetVersion() > right.GetVersion()
				}
				return left.GetVersion() < right.GetVersion()
			}
		case stdlv1.SortOrder_FIELD_PRIORITY:
			if left.GetPriority() != right.GetPriority() {
				if order.GetDescending() {
					return left.GetPriority() > right.GetPriority()
				}
				return left.GetPriority() < right.GetPriority()
			}
		}
		return taskIDs[i] < taskIDs[j]
	})
}

// Write validates the complete batch before returning dummy entries.
func (s *Server) Write(_ context.Context, batch *stdlv1.WriteRequest) (*stdlv1.WriteResponse, error) {
	ops := batch.GetOps()
	if len(ops) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one write is required")
	}

	// Validate the complete batch before computing or returning any entries.
	for i, op := range ops {
		if err := validateWriteOp(i, op); err != nil {
			return nil, err
		}
	}

	out := &stdlv1.WriteResponse{}
	deleted := make(map[string]bool)
	for i, op := range ops {
		entry := dummyEntry(op.GetTaskId())
		created := entry == nil
		current := entry.GetVersion()
		switch {
		case op.IfExists && created:
			return nil, writecond.Failed(i, op.TaskId, "ifExists=true", current)
		case op.IfVersion != nil && *op.IfVersion != current:
			return nil, writecond.Failed(i, op.TaskId, fmt.Sprintf("ifVersion=%d", *op.IfVersion), current)
		}

		switch action := op.GetAction().(type) {
		case *stdlv1.Op_Delete:
			if !action.Delete {
				return nil, status.Error(codes.InvalidArgument, "delete must be true")
			}
			out.Results = append(out.Results, &stdlv1.OpResult{Deleted: entry != nil && !deleted[op.TaskId]})
			deleted[op.TaskId] = true
			continue
		case *stdlv1.Op_Set:
			set := action.Set
			priority := defaultPriority
			if set.Priority != nil {
				priority = *set.Priority
			}
			entry = &stdlv1.Entry{TaskId: op.TaskId,
				Title: set.Title, Description: set.Description, Participants: slices.Clone(set.Participants),
				Priority: priority, Completed: set.Completed,
			}

		case *stdlv1.Op_ModifyFields, *stdlv1.Op_AppendParticipants:
			if created {
				entry = &stdlv1.Entry{TaskId: op.TaskId, Priority: defaultPriority}
			} else {
				dummyEntryForNode(entry, s.NodeID)
			}
			if err := applyDummyMutation(entry, op); err != nil {
				return nil, status.Errorf(codes.InvalidArgument, "task-id %q: %v", op.TaskId, err)
			}
		default:
			return nil, status.Errorf(codes.InvalidArgument, "task-id %q: unsupported update operation", op.GetTaskId())
		}
		version, err := nextVersion(current)
		if err != nil {
			return nil, err
		}
		entry.Version = version
		out.Results = append(out.Results, &stdlv1.OpResult{Entry: entry, Created: created})
	}
	return out, nil
}

func validateWriteOp(i int, op *stdlv1.Op) error {
	if op == nil {
		return status.Error(codes.InvalidArgument, "write item cannot be null")
	}
	if op.GetTaskId() == "" {
		return status.Error(codes.InvalidArgument, "task-id is required")
	}
	if err := writecond.Validate(i, op.TaskId, op.IfVersion, op.IfExists); err != nil {
		return err
	}
	if op.GetAction() == nil {
		return status.Errorf(codes.InvalidArgument, "task-id %q: no write operation", op.GetTaskId())
	}
	switch action := op.GetAction().(type) {
	case *stdlv1.Op_Set:
		if err := validateSetBody(action.Set); err != nil {
			return status.Errorf(codes.InvalidArgument, "task-id %q: %v", op.GetTaskId(), err)
		}
	case *stdlv1.Op_ModifyFields, *stdlv1.Op_AppendParticipants:
		if err := mutation.Validate(op); err != nil {
			return status.Errorf(codes.InvalidArgument, "operation %d: task-id %q: %v", i, op.TaskId, err)
		}
	}
	return nil
}

func nextVersion(current int64) (int64, error) {
	if current == math.MaxInt64 {
		return 0, status.Error(codes.OutOfRange, "task version exhausted")
	}
	return current + 1, nil
}

func validateSetBody(body *stdlv1.SetBody) error {
	if body == nil {
		return fmt.Errorf("entryBody is required")
	}
	if body.Priority != nil && (*body.Priority < 1 || *body.Priority > 5) {
		return fmt.Errorf("priority must be between 1 and 5")
	}
	if len(body.GetParticipants()) > mutation.MaxParticipants {
		return fmt.Errorf("participants cannot contain more than 5 entries")
	}
	return nil
}

// Write has validated the oneof and every supplied property before applying it.
func applyDummyMutation(body *stdlv1.Entry, op *stdlv1.Op) error {
	switch action := op.GetAction().(type) {
	case *stdlv1.Op_ModifyFields:
		p := action.ModifyFields
		if p.Title != nil {
			body.Title = *p.Title
		}
		if p.Description != nil {
			body.Description = *p.Description
		}
		if p.Priority != nil {
			body.Priority = *p.Priority
		}
		if p.Completed != nil {
			body.Completed = *p.Completed
		}
		if p.Participants != nil {
			body.Participants = slices.Clone(p.Participants.Participants)
		}
	case *stdlv1.Op_AppendParticipants:
		if len(body.Participants)+len(action.AppendParticipants.Participants) > mutation.MaxParticipants {
			return fmt.Errorf("resulting list exceeds five participants")
		}
		body.Participants = append(body.Participants, action.AppendParticipants.Participants...)
	}
	return nil
}
