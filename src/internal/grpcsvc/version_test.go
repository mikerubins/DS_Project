package grpcsvc

import (
	"math"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNextVersion(t *testing.T) {
	for _, tc := range []struct {
		current, want int64
		code          codes.Code
	}{
		{0, 1, codes.OK},
		{1, 2, codes.OK},
		{math.MaxInt64 - 1, math.MaxInt64, codes.OK},
		{math.MaxInt64, 0, codes.OutOfRange},
	} {
		got, err := nextVersion(tc.current)
		if got != tc.want || status.Code(err) != tc.code {
			t.Errorf("nextVersion(%d) = %d, %v; want %d, %v", tc.current, got, err, tc.want, tc.code)
		}
	}
}
