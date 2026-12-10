// Package writecond defines validation and error details shared by conditional writes.
package writecond

import (
	"fmt"
	"strconv"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Validate(index int, taskID string, version *int64, exists bool) error {
	switch {
	case version != nil && exists:
		return status.Errorf(codes.InvalidArgument, "operation %d: task-id %q: give at most one of ifVersion and ifExists", index, taskID)
	case version != nil && *version < 0:
		return status.Errorf(codes.InvalidArgument, "operation %d: task-id %q: ifVersion cannot be negative", index, taskID)
	}
	return nil
}

// Failed reports the current version when the task exists. Zero denotes absence.
func Failed(index int, taskID, condition string, current int64) error {
	actual := "task is absent"
	var version *int64
	if current != 0 {
		version = &current
		actual = "current version is " + strconv.FormatInt(current, 10)
	}
	message := fmt.Sprintf("operation %d: task-id %q: %s failed (%s)", index, taskID, condition, actual)
	return ConflictError(message, index, taskID, condition, version)
}

// ConflictError attaches machine-readable conflict details to a failure message.
func ConflictError(message string, index int, taskID, condition string, current *int64) error {
	md := map[string]string{"index": strconv.Itoa(index), "task_id": taskID}
	if condition != "" {
		md["condition"] = condition
	}
	if current != nil {
		md["current"] = strconv.FormatInt(*current, 10)
	}
	st := status.New(codes.FailedPrecondition, message)
	withDetails, err := st.WithDetails(&errdetails.ErrorInfo{Reason: "CONDITION_FAILED", Domain: "stdl", Metadata: md})
	if err != nil {
		return st.Err()
	}
	return withDetails.Err()
}

func Current(err error) *int64 {
	for _, detail := range status.Convert(err).Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.Domain == "stdl" && info.Reason == "CONDITION_FAILED" {
			if v, err := strconv.ParseInt(info.Metadata["current"], 10, 64); err == nil {
				return &v
			}
		}
	}
	return nil
}
