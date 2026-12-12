package grpcsvc

import (
	"math"
	"testing"

	pb "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWriteVersions(t *testing.T) {
	for _, tc := range []struct {
		current, want int64
		code          codes.Code
	}{
		{0, 1, codes.OK},
		{1, 2, codes.OK},
		{math.MaxInt64 - 1, math.MaxInt64, codes.OK},
		{math.MaxInt64, 0, codes.OutOfRange},
	} {
		state := &pb.State{}
		if tc.current > 0 {
			state.Entries = map[string]*pb.Entry{"a": {TaskId: "a", Priority: 3, Version: tc.current}}
		}
		server := testServer(t, state)
		var req pb.WriteRequest
		parseText(t, `ops:{task_id:"a" set:{}}`, &req)
		out, err := server.Write(t.Context(), &req)
		if status.Code(err) != tc.code || (err != nil && out != nil) {
			t.Fatalf("write at version %d: %v, %v", tc.current, out, err)
		}
		if err == nil && (out.Results[0].Entry.Version != tc.want || out.Results[0].Created != (tc.current == 0)) {
			t.Fatalf("write at version %d: got %v, want version %d", tc.current, out, tc.want)
		}
	}
}
