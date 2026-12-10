package api

import (
	"encoding/json"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
)

func TestTaskContentSchemas(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromData(Spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := doc.Validate(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		schema, input string
		valid         bool
	}{
		{"SetBody", `{"title":"edit","participants":["sam"],"priority":2,"completed":false}`, true},
		{"SetBody", `{"priority":0}`, false},
		{"Entry", `{"task-id":"a","title":"edit","description":"","participants":[],"completed":false,"priority":5,"version":2}`, true},
		{"TaskIDOnly", `{"task-id":"a"}`, true}, // taskIdsOnly projection
		{"ModifyAction", `{"completed":false,"title":"","participants":["sam"]}`, true},
		{"ModifyAction", `{"participants":[]}`, true},
		{"AppendAction", `{"participants":["a","b","c","d","e","f"]}`, false},
		{"SetTasksBody", `{"entries":[{"task-id":"new"}]}`, false},
		{"ModifyTasksBody", `{"ops":[{"task-id":"new","entryMutables":null}]}`, false},
		{"BatchCondition", `{"ifVersion":0,"ifExists":false}`, true},
		{"BatchCondition", `{"ifVersion":-1}`, false},
		{"BatchCondition", `{"ifVersion":null}`, false},
		{"AppendAction", `{"participants":[]}`, true},
		{"SetBody", `{}`, true},
	} {
		var input any
		if err := json.Unmarshal([]byte(tc.input), &input); err != nil {
			t.Fatal(err)
		}
		err := doc.Components.Schemas[tc.schema].Value.VisitJSON(input)
		if (err == nil) != tc.valid {
			t.Errorf("%s %s: valid = %t, want %t (%v)", tc.schema, tc.input, err == nil, tc.valid, err)
		}
	}
}
