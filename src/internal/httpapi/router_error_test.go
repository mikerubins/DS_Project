package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
)

func TestRouterParameterErrors(t *testing.T) {
	handler := NewHTTPHandler(nil, http.NewServeMux())
	for _, tc := range []struct{ method, query, parameter string }{
		{"GET", "?limit=abc", "limit"},
		{"GET", "?priority=abc", "priority"},
		{"GET", "?completed=abc", "completed"},
		{"DELETE", "", "task-id"},
	} {
		t.Run(tc.method+"/"+tc.parameter, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, "/v1/tasks"+tc.query, nil)
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			t.Logf("%d %s %s", res.Code, res.Header().Get("Content-Type"), res.Body.String())
			if res.Code != http.StatusBadRequest || res.Header().Get("Content-Type") != "application/problem+json" {
				t.Fatalf("unexpected response: %d %v %s", res.Code, res.Header(), res.Body)
			}
			var problem rest.Problem
			if err := json.Unmarshal(res.Body.Bytes(), &problem); err != nil {
				t.Fatal(err)
			}
			if problem.Status != res.Code || problem.Title != "Bad Request" || problem.Detail == nil || !strings.Contains(*problem.Detail, tc.parameter) {
				t.Fatalf("unexpected problem: %s", res.Body)
			}
		})
	}
}
