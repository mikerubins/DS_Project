package grpcsvc

import (
	"slices"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/mutation"
	"github.com/mikerubins/DS_Project/stdl/internal/writecond"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func validateReadRequest(req *pb.ReadRequest) error {
	if req == nil {
		return status.Error(codes.InvalidArgument, "read request is required")
	}

	if slices.Contains(req.GetTaskIds().GetTaskIds(), "") {
		return status.Error(codes.InvalidArgument, "task-id cannot be empty")
	}
	if _, ok := pb.SortOrder_Field_name[int32(req.GetSort().GetField())]; !ok {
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
	if single, ok := req.Select.(*pb.ReadRequest_TaskId); ok && single.TaskId == "" {
		return status.Error(codes.InvalidArgument, "task-id is required")
	}
	return nil
}

func validateWriteOp(i int, op *pb.Op) error {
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
	case *pb.Op_Set:
		if err := mutation.ValidateSet(action.Set); err != nil {
			return status.Errorf(codes.InvalidArgument, "task-id %q: %v", op.GetTaskId(), err)
		}
	case *pb.Op_ModifyFields, *pb.Op_AppendParticipants:
		if err := mutation.Validate(op); err != nil {
			return status.Errorf(codes.InvalidArgument, "operation %d: task-id %q: %v", i, op.TaskId, err)
		}
	}
	return nil
}
