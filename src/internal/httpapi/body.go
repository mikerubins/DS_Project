package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/mikerubins/DS_Project/stdl/api"
)

// Use the same schemas the generated server advertises. Validate before binding:
// ordinary Go fields lose nulls, missing required properties and retired members.
var writeBodies = func() map[string]*openapi3.Schema {
	doc, err := openapi3.NewLoader().LoadFromData(api.Spec)
	if err != nil {
		panic(err)
	}
	bodies := make(map[string]*openapi3.Schema)
	for path, item := range doc.Paths.Map() {
		for method, op := range item.Operations() {
			if op.RequestBody != nil {
				// oapi-codegen converts hyphens in ServeMux wildcards to underscores.
				muxPath := strings.ReplaceAll(path, "{task-id}", "{task_id}")
				bodies[method+" /v1"+muxPath] = op.RequestBody.Value.Content["application/json"].Schema.Value
			}
		}
	}
	return bodies
}()

// The generated runtime binds a ValidatedValue directly, preserving exact JSON
// member names and integer precision. It may also read the original bytes.
type validatedJSON struct {
	io.ReadCloser
	value any
}

func (body validatedJSON) ValidatedValue() any { return body.value }

func validateWriteBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if schema := writeBodies[r.Pattern]; schema != nil {
			if err := checkJSONBody(r, schema); err != nil {
				writeProblem(w, http.StatusBadRequest, err.Error(), nil)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func checkJSONBody(r *http.Request, schema *openapi3.Schema) error {
	defer r.Body.Close()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		return err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return fmt.Errorf("expected a JSON request body: %w", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errors.New("expected one JSON request body")
	}
	// Do not apply schema defaults here. PATCH must preserve omitted properties.
	if err := schema.VisitJSON(value, openapi3.VisitAsRequest()); err != nil {
		var schemaErr *openapi3.SchemaError
		if errors.As(err, &schemaErr) {
			return fmt.Errorf("invalid request at %v: %s", schemaErr.JSONPointer(), schemaErr.Reason)
		}
		return err
	}

	content, ok := value.(map[string]any)
	if !ok {
		return errors.New("expected a JSON object")
	}
	if err := rejectRetiredFields(content); err != nil {
		return err
	}
	if r.PathValue("task_id") == "" {
		batch := "entries"
		if r.Method == http.MethodPatch {
			batch = "ops"
		}
		items, ok := content[batch].([]any)
		if !ok {
			return fmt.Errorf("expected an array of %s", batch)
		}
		for i, value := range items {
			item, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("operation %d: expected an object", i)
			}
			if err := rejectRetiredFields(item); err != nil {
				return fmt.Errorf("operation %d: %w", i, err)
			}
		}
	}
	r.Body = validatedJSON{ReadCloser: io.NopCloser(bytes.NewReader(raw)), value: value}
	return nil
}

func rejectRetiredFields(obj map[string]any) error {
	for key, value := range obj {
		switch key {
		case "entryBody", "entryMutables":
			return fmt.Errorf("unexpected wrapper %q", key)
		case "name", "task", "taskId", "version", "versionMutable", "incrementVersion",
			"nameMutable", "descriptionMutable", "participantsMutable", "priorityMutable", "completedMutable":
			return fmt.Errorf("field %q is not writable", key)
		case "modifyFields":
			fields, _ := value.(map[string]any)
			for field := range fields {
				switch field {
				case "title", "description", "participants", "priority", "completed":
				default:
					return fmt.Errorf("field %q is not supported in modifyFields", field)
				}
			}
		case "appendParticipants":
			if nested, ok := value.(map[string]any); ok {
				if err := rejectRetiredFields(nested); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
