package grpcsvc

import (
	"strconv"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/writecond"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func readCommand(req *pb.ReadRequest) (*pb.Command, error) {
	if err := validateReadRequest(req); err != nil {
		return nil, err
	}
	read := &pb.Read{Sort: req.Sort, Limit: req.Limit, TaskIdsOnly: req.TaskIdsOnly}
	switch s := req.Select.(type) {
	case *pb.ReadRequest_TaskId:
		read.Select = &pb.Read_TaskId{TaskId: s.TaskId}
	case *pb.ReadRequest_TaskIds:
		read.Select = &pb.Read_TaskIds{TaskIds: s.TaskIds}
	case *pb.ReadRequest_Prefix:
		read.Select = &pb.Read_Prefix{Prefix: s.Prefix}
	case *pb.ReadRequest_Range:
		read.Select = &pb.Read_Range{Range: s.Range}
	case *pb.ReadRequest_Participants:
		read.Select = &pb.Read_Participants{Participants: s.Participants}
	case *pb.ReadRequest_Priorities:
		read.Select = &pb.Read_Priorities{Priorities: s.Priorities}
	case *pb.ReadRequest_Completed:
		read.Select = &pb.Read_Completed{Completed: s.Completed}
	}
	return &pb.Command{Kind: &pb.Command_Read{Read: read}}, nil
}

func writeCommand(req *pb.WriteRequest) (*pb.Command, error) {
	if len(req.GetOps()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one write is required")
	}
	write := &pb.Write{}
	for i, op := range req.Ops {
		if err := validateWriteOp(i, op); err != nil {
			return nil, err
		}
		m := &pb.Mutation{TaskId: op.TaskId}
		switch a := op.Action.(type) {
		case *pb.Op_Set:
			m.Change = &pb.Mutation_Set{Set: a.Set}
		case *pb.Op_ModifyFields:
			m.Change = &pb.Mutation_ModifyFields{ModifyFields: a.ModifyFields}
		case *pb.Op_AppendParticipants:
			m.Change = &pb.Mutation_AppendParticipants{AppendParticipants: a.AppendParticipants}
		case *pb.Op_Delete:
			if !a.Delete {
				return nil, status.Error(codes.InvalidArgument, "delete must be true")
			}
			m.Change = &pb.Mutation_Delete{Delete: true}
		}
		switch {
		case op.IfVersion != nil:
			m.Condition = &pb.Condition{Check: &pb.Condition_Version{Version: *op.IfVersion}}
		case op.IfExists:
			m.Condition = &pb.Condition{Check: &pb.Condition_Exists{Exists: true}}
		}
		write.Mutations = append(write.Mutations, m)
	}
	return &pb.Command{Kind: &pb.Command_Write{Write: write}}, nil
}

func readResponses(result *pb.Result) ([]*pb.ReadResponse, error) {
	if err := resultError(result); err != nil {
		return nil, err
	}
	out := make([]*pb.ReadResponse, 0, len(result.Entries)+1)
	for _, entry := range result.Entries {
		if entry == nil {
			return nil, status.Error(codes.Internal, "missing read result entry")
		}
		out = append(out, &pb.ReadResponse{Entry: entry})
	}
	return append(out, &pb.ReadResponse{Fin: true}), nil
}

func writeResponse(result *pb.Result, ops ...*pb.Op) (*pb.WriteResponse, error) {
	if err := resultError(result, ops...); err != nil {
		return nil, err
	}
	out := &pb.WriteResponse{}
	for _, change := range result.Changes {
		if change == nil {
			return nil, status.Error(codes.Internal, "missing write result change")
		}
		out.Results = append(out.Results, &pb.OpResult{
			Entry: change.Entry, Created: change.Created, Deleted: change.Deleted,
		})
	}
	return out, nil
}

func resultError(result *pb.Result, ops ...*pb.Op) error {
	if result == nil {
		return status.Error(codes.Internal, "missing state machine result")
	}
	switch result.Code {
	case pb.Code_CODE_OK:
		return nil
	case pb.Code_CODE_NOT_FOUND:
		return status.Error(codes.NotFound, result.Message)
	case pb.Code_CODE_FAILED_PRECONDITION:
		if c := result.Conflict; c != nil {
			// Conflict identifies the failed operation. Its requested condition
			// belongs to the original write and is included in gRPC ErrorInfo.
			i := int(c.Index)
			var condition string
			if i >= 0 && i < len(ops) {
				op := ops[i]
				if op.GetIfExists() {
					condition = "ifExists=true"
				} else if op.IfVersion != nil {
					condition = "ifVersion=" + strconv.FormatInt(*op.IfVersion, 10)
				}
			}
			return writecond.ConflictError(result.Message, i, c.TaskId, condition, c.CurrentVersion)
		}
		return status.Error(codes.FailedPrecondition, result.Message)
	case pb.Code_CODE_INVALID_ARGUMENT:
		return status.Error(codes.InvalidArgument, result.Message)
	case pb.Code_CODE_OUT_OF_RANGE:
		return status.Error(codes.OutOfRange, result.Message)
	default:
		return status.Error(codes.Internal, result.Message)
	}
}
