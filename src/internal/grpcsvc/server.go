// Package grpcsvc implements the To-Do List gRPC service.
package grpcsvc

import (
	"context"
	"errors"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/executor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedTodoListServiceServer
	exec *executor.Executor
}

func New(exec *executor.Executor) *Server {
	return &Server{exec: exec}
}

func (s *Server) Read(req *pb.ReadRequest, stream pb.TodoListService_ReadServer) error {
	cmd, err := readCommand(req)
	if err != nil {
		return err
	}
	result, err := s.exec.Submit(stream.Context(), cmd)
	if err != nil {
		return executorError(err)
	}
	responses, err := readResponses(result)
	if err != nil {
		return err
	}
	for _, response := range responses {
		if err := stream.Send(response); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) Write(ctx context.Context, req *pb.WriteRequest) (*pb.WriteResponse, error) {
	cmd, err := writeCommand(req)
	if err != nil {
		return nil, err
	}
	result, err := s.exec.Submit(ctx, cmd)
	if err != nil {
		return nil, executorError(err)
	}
	return writeResponse(result, req.Ops...)
}

func executorError(err error) error {
	switch {
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	case errors.Is(err, executor.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
