// Package httpapi translates the REST API to the STDList gRPC API.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"strconv"
	"strings"

	"github.com/mikerubins/DS_Project/stdl/internal/mutation"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mikerubins/DS_Project/stdl/gen/rest"
	stdlv1 "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/writecond"
)

type Handlers struct {
	STDL stdlv1.STDListClient
}

var _ rest.StrictServerInterface = (*Handlers)(nil)

func NewHTTPHandler(stdl stdlv1.STDListClient, mux *http.ServeMux) http.Handler {
	strict := rest.NewStrictHandlerWithOptions(&Handlers{STDL: stdl}, []rest.StrictMiddlewareFunc{collectionParameters}, rest.StrictHTTPServerOptions{
		RequestErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			writeProblem(w, http.StatusBadRequest, err.Error(), nil)
		},
		ResponseErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			writeProblem(w, httpStatusFromGRPC(err), errorMessage(err), writecond.Current(err))
		},
	})
	return rest.HandlerWithOptions(strict, rest.StdHTTPServerOptions{
		BaseRouter: mux, BaseURL: "/v1", Middlewares: []rest.MiddlewareFunc{validateWriteBody},
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			writeProblem(w, http.StatusBadRequest, err.Error(), nil)
		},
	})
}

// Reject retired selectors so an old filtered request cannot become a read
// of the whole collection. Batch write conditions belong to individual items.
func collectionParameters(next rest.StrictHandlerFunc, operation string) rest.StrictHandlerFunc {
	switch operation {
	case "GetTasks", "DeleteTasks", "ModifyTasks", "SetTasks":
	default:
		return next
	}
	return func(ctx context.Context, w http.ResponseWriter, r *http.Request, req any) (any, error) {
		if operation == "GetTasks" || operation == "DeleteTasks" {
			q := r.URL.Query()
			if q.Has("task") {
				return nil, status.Error(codes.InvalidArgument, "use the task-id query parameter")
			}
			if operation == "GetTasks" && (q.Has("byOpen") || q.Has("byCompleted")) {
				return nil, status.Error(codes.InvalidArgument, "use completed=true or completed=false")
			}
		}
		if operation != "GetTasks" && (len(r.Header.Values("If-Match")) != 0 || len(r.Header.Values("If-None-Match")) != 0) {
			return nil, status.Error(codes.InvalidArgument, "conditional headers apply only to single-task writes")
		}
		return next(ctx, w, r, req)
	}
}

// GetTasks converts the collection-query filters into one Read RPC and returns
// the complete server stream as an ordered EntryList.
func (h *Handlers) GetTasks(ctx context.Context, req rest.GetTasksRequestObject) (rest.GetTasksResponseObject, error) {
	p := req.Params
	sort, err := toProtoSort(p.Sort)
	if err != nil {
		return nil, err
	}
	query := &stdlv1.ReadRequest{Sort: sort, Limit: deref(p.Limit), TasksOnly: deref(p.TasksOnly)}
	selectors := 0
	if p.TaskId != nil {
		query.Select = &stdlv1.ReadRequest_TaskIds{TaskIds: &stdlv1.TaskList{TaskIds: *p.TaskId}}
		selectors++
	}
	if p.Participant != nil {
		query.Select = &stdlv1.ReadRequest_Participants{Participants: &stdlv1.ParticipantList{Participants: *p.Participant}}
		selectors++
	}
	if p.Priority != nil {
		query.Select = &stdlv1.ReadRequest_Priorities{Priorities: &stdlv1.PriorityList{Priorities: *p.Priority}}
		selectors++
	}
	if p.Prefix != nil {
		query.Select = &stdlv1.ReadRequest_Prefix{Prefix: *p.Prefix}
		selectors++
	}
	if p.From != nil || p.To != nil {
		query.Select = &stdlv1.ReadRequest_Range{Range: &stdlv1.TaskRange{From: deref(p.From), To: deref(p.To)}}
		selectors++
	}
	if p.Completed != nil {
		query.Select = &stdlv1.ReadRequest_Completed{Completed: *p.Completed}
		selectors++
	}
	if selectors > 1 {
		return nil, status.Error(codes.InvalidArgument, "read selectors are mutually exclusive")
	}
	stream, err := h.STDL.Read(ctx, query)
	if err != nil {
		return nil, err
	}
	entries, err := recvEntries(stream)
	if err != nil {
		return nil, err
	}
	var response rest.ReadList
	if query.TasksOnly {
		ids := make([]rest.TaskIDOnly, 0, len(entries))
		for _, entry := range entries {
			ids = append(ids, rest.TaskIDOnly{TaskId: entry.TaskId})
		}
		err = response.FromTaskIDList(rest.TaskIDList{Entries: ids})
	} else {
		err = response.FromEntryList(rest.EntryList{Entries: entriesFromProto(entries)})
	}
	return rest.GetTasks200JSONResponse(response), err
}

// SetTasks validates and forwards a batch of create-or-replace operations to
// one Write request, preserving request order in the response.
func (h *Handlers) SetTasks(ctx context.Context, req rest.SetTasksRequestObject) (rest.SetTasksResponseObject, error) {
	if req.Body == nil {
		return nil, status.Error(codes.InvalidArgument, "request body is required")
	}
	if len(req.Body.Entries) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one entry is required")
	}

	updates := make([]*stdlv1.WriteItem, 0, len(req.Body.Entries))
	for i, item := range req.Body.Entries {
		if item.TaskId == "" {
			return nil, status.Error(codes.InvalidArgument, "task-id is required")
		}
		body := setBodyToProto(item.EntryBody)
		update := &stdlv1.WriteItem{
			TaskId: item.TaskId,
			Op:     &stdlv1.WriteItem_EntryBody{EntryBody: body},
		}
		if err := applyBatchCondition(i, update, item.IfVersion, item.IfExists); err != nil {
			return nil, err
		}
		updates = append(updates, update)
	}
	out, err := h.write(ctx, updates)
	if err != nil {
		return nil, err
	}
	return rest.SetTasks200JSONResponse{Entries: writeEntries(out)}, nil
}

// ModifyTasks translates each task mutation into an EntryMutable WriteItem
// and sends the complete batch through one atomic Write request.
func (h *Handlers) ModifyTasks(ctx context.Context, req rest.ModifyTasksRequestObject) (rest.ModifyTasksResponseObject, error) {
	if req.Body == nil {
		return nil, status.Error(codes.InvalidArgument, "request body is required")
	}
	if len(req.Body.Ops) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one operation is required")
	}

	updates := make([]*stdlv1.WriteItem, 0, len(req.Body.Ops))
	for i, item := range req.Body.Ops {
		if item.TaskId == "" {
			return nil, status.Error(codes.InvalidArgument, "task-id is required")
		}
		mutables, err := entryMutablesToProto(item.EntryMutables)
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "task-id %q: %v", item.TaskId, err)
		}
		update := &stdlv1.WriteItem{
			TaskId: item.TaskId,
			Op:     &stdlv1.WriteItem_EntryMutable{EntryMutable: mutables},
		}
		if err := applyBatchCondition(i, update, item.IfVersion, item.IfExists); err != nil {
			return nil, err
		}
		updates = append(updates, update)
	}
	out, err := h.write(ctx, updates)
	if err != nil {
		return nil, err
	}
	return rest.ModifyTasks200JSONResponse{Entries: writeEntries(out)}, nil
}

// DeleteTasks forwards a deduplicated task list as one Write request.
func (h *Handlers) DeleteTasks(ctx context.Context, req rest.DeleteTasksRequestObject) (rest.DeleteTasksResponseObject, error) {
	if len(req.Params.TaskId) == 0 {
		return nil, status.Error(codes.InvalidArgument, "at least one task-id is required")
	}
	deletes := make([]*stdlv1.WriteItem, 0, len(req.Params.TaskId))
	seen := make(map[string]bool)
	for _, taskID := range req.Params.TaskId {
		if taskID == "" {
			return nil, status.Error(codes.InvalidArgument, "task-id cannot be empty")
		}
		if seen[taskID] {
			continue
		}
		seen[taskID] = true
		deletes = append(deletes, &stdlv1.WriteItem{TaskId: taskID, Op: &stdlv1.WriteItem_Delete{Delete: true}})
	}
	out, err := h.write(ctx, deletes)
	if err != nil {
		return nil, err
	}
	var deleted int32
	for _, result := range out.Results {
		if result.Deleted {
			deleted++
		}
	}
	return rest.DeleteTasks200JSONResponse{Deleted: deleted}, nil
}

// GetTask returns one task from a completed Read stream.
func (h *Handlers) GetTask(ctx context.Context, req rest.GetTaskRequestObject) (rest.GetTaskResponseObject, error) {
	if req.TaskId == "" {
		return nil, status.Error(codes.InvalidArgument, "task-id is required")
	}
	entry, err := h.readTask(ctx, req.TaskId)
	if err != nil {
		return nil, err
	}
	body := entryFromProto(entry)
	etag := ptr(etagForVersion(entry.Version))
	return rest.GetTask200JSONResponse{
		Body:    body,
		Headers: rest.GetTask200ResponseHeaders{ETag: etag},
	}, nil
}

func (h *Handlers) readTask(ctx context.Context, taskID string) (*stdlv1.Entry, error) {
	stream, err := h.STDL.Read(ctx, &stdlv1.ReadRequest{
		Select: &stdlv1.ReadRequest_TaskId{TaskId: taskID},
	})
	if err != nil {
		return nil, err
	}
	entries, err := recvEntries(stream)
	if err != nil {
		return nil, err
	}
	if len(entries) != 1 {
		return nil, status.Errorf(codes.Internal, "expected one entry for task-id %q, got %d", taskID, len(entries))
	}
	return entries[0], nil
}

// SetTask converts the conditional headers and REST body into one create-or-replace
// WriteItem. Created=true selects the 201 response; otherwise 200 is used.
func (h *Handlers) SetTask(ctx context.Context, req rest.SetTaskRequestObject) (rest.SetTaskResponseObject, error) {
	if req.TaskId == "" {
		return nil, status.Error(codes.InvalidArgument, "task-id is required")
	}
	if req.Body == nil {
		return nil, status.Error(codes.InvalidArgument, "request body is required")
	}
	item := &stdlv1.WriteItem{TaskId: req.TaskId, Op: &stdlv1.WriteItem_EntryBody{EntryBody: setBodyToProto(*req.Body)}}
	if err := h.applyHeaders(ctx, item, req.Params.IfMatch, (*string)(req.Params.IfNoneMatch)); err != nil {
		return nil, err
	}
	out, err := h.write(ctx, []*stdlv1.WriteItem{item})
	if err != nil {
		return nil, err
	}
	entry := entryFromProto(out.Results[0].Entry)
	etag := ptr(etagForVersion(out.Results[0].Entry.Version))
	if out.Results[0].Created {
		return rest.SetTask201JSONResponse{Body: entry, Headers: rest.SetTask201ResponseHeaders{ETag: etag}}, nil
	}
	return rest.SetTask200JSONResponse{Body: entry, Headers: rest.SetTask200ResponseHeaders{ETag: etag}}, nil
}

// ModifyTask validates exactly one mutation action and forwards it to Write.
func (h *Handlers) ModifyTask(ctx context.Context, req rest.ModifyTaskRequestObject) (rest.ModifyTaskResponseObject, error) {
	if req.TaskId == "" {
		return nil, status.Error(codes.InvalidArgument, "task-id is required")
	}
	if req.Body == nil {
		return nil, status.Error(codes.InvalidArgument, "request body is required")
	}
	mutables, err := entryMutablesToProto(*req.Body)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	item := &stdlv1.WriteItem{TaskId: req.TaskId, Op: &stdlv1.WriteItem_EntryMutable{EntryMutable: mutables}}
	if err := h.applyHeaders(ctx, item, req.Params.IfMatch, (*string)(req.Params.IfNoneMatch)); err != nil {
		return nil, err
	}
	out, err := h.write(ctx, []*stdlv1.WriteItem{item})
	if err != nil {
		return nil, err
	}
	result := out.Results[0]
	entry := entryFromProto(result.Entry)
	etag := ptr(etagForVersion(result.Entry.Version))
	if result.Created {
		return rest.ModifyTask201JSONResponse{Body: entry, Headers: rest.ModifyTask201ResponseHeaders{ETag: etag}}, nil
	}
	return rest.ModifyTask200JSONResponse{
		Body: entry, Headers: rest.ModifyTask200ResponseHeaders{ETag: etag},
	}, nil
}

// DeleteTask forwards one conditional delete and returns 204 on success.
func (h *Handlers) DeleteTask(ctx context.Context, req rest.DeleteTaskRequestObject) (rest.DeleteTaskResponseObject, error) {
	if req.TaskId == "" {
		return nil, status.Error(codes.InvalidArgument, "task-id is required")
	}
	item := &stdlv1.WriteItem{TaskId: req.TaskId, Op: &stdlv1.WriteItem_Delete{Delete: true}}
	if err := h.applyHeaders(ctx, item, req.Params.IfMatch, (*string)(req.Params.IfNoneMatch)); err != nil {
		return nil, err
	}
	if _, err := h.write(ctx, []*stdlv1.WriteItem{item}); err != nil {
		return nil, err
	}
	return rest.DeleteTask204Response{}, nil
}

func recvEntries(stream stdlv1.STDList_ReadClient) ([]*stdlv1.Entry, error) {
	var entries []*stdlv1.Entry
	finished := false
	for {
		message, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if !finished {
				return nil, status.Error(codes.Unavailable, "read stream ended without fin")
			}
			return entries, nil
		}
		if err != nil {
			return nil, err
		}
		if finished {
			return nil, status.Error(codes.Internal, "server sent a read response after fin")
		}
		if message.GetFin() {
			if message.GetEntry() != nil {
				return nil, status.Error(codes.Internal, "final read response contains an entry")
			}
			finished = true
			continue
		}
		if message.GetEntry() == nil {
			return nil, status.Error(codes.Internal, "server returned an empty read response")
		}
		entries = append(entries, message.GetEntry())
	}
}

func (h *Handlers) write(ctx context.Context, items []*stdlv1.WriteItem) (*stdlv1.WriteResponse, error) {
	out, err := h.STDL.Write(ctx, &stdlv1.WriteRequest{Items: items})
	if err != nil {
		return nil, err
	}
	if len(out.GetResults()) != len(items) {
		return nil, status.Error(codes.Internal, "wrong write result count")
	}
	for i, result := range out.Results {
		if result == nil || (!items[i].GetDelete() && result.Entry == nil) {
			return nil, status.Error(codes.Internal, "invalid write result")
		}
	}
	return out, nil
}

func writeEntries(out *stdlv1.WriteResponse) []rest.Entry {
	entries := make([]rest.Entry, 0, len(out.Results))
	for _, result := range out.Results {
		entries = append(entries, entryFromProto(result.Entry))
	}
	return entries
}

func entryMutablesToProto(mutables rest.EntryMutables) (*stdlv1.EntryMutables, error) {
	if (mutables.ModifyFields == nil) == (mutables.AppendParticipants == nil) {
		return nil, errors.New("give exactly one of modifyFields or appendParticipants")
	}

	result := &stdlv1.EntryMutables{}
	if m := mutables.ModifyFields; m != nil {
		patch := &stdlv1.ModifyAction{Title: m.Title, Description: m.Description, Priority: m.Priority, Completed: m.Completed}
		if m.Participants != nil {
			patch.Participants = &stdlv1.ParticipantList{Participants: *m.Participants}
		}
		result.Action = &stdlv1.EntryMutables_ModifyFields{ModifyFields: patch}
	} else {
		result.Action = &stdlv1.EntryMutables_AppendParticipants{
			AppendParticipants: &stdlv1.AppendAction{Participants: mutables.AppendParticipants.Participants},
		}
	}
	return result, mutation.Validate(result)
}

func toProtoSort(value *rest.GetTasksParamsSort) (*stdlv1.SortOrder, error) {
	if value == nil {
		return nil, nil
	}
	name, descending := strings.CutPrefix(string(*value), "-")
	order := &stdlv1.SortOrder{Descending: descending}
	switch name {
	case "version":
		order.Field = stdlv1.SortOrder_FIELD_VERSION
	case "priority":
		order.Field = stdlv1.SortOrder_FIELD_PRIORITY
	case "task-id":
		order.Field = stdlv1.SortOrder_FIELD_TASK_ID
	default:
		return nil, status.Errorf(codes.InvalidArgument, "invalid sort value %q", *value)
	}
	return order, nil
}

func setBodyToProto(body rest.SetBody) *stdlv1.SetBody {
	return &stdlv1.SetBody{
		Title:        deref(body.Title),
		Description:  deref(body.Description),
		Participants: deref(body.Participants),
		Priority:     body.Priority,
		Completed:    deref(body.Completed),
	}
}

func entryFromProto(entry *stdlv1.Entry) rest.Entry {
	return rest.Entry{TaskId: entry.TaskId, Title: entry.Title, Description: entry.Description,
		Participants: append([]string{}, entry.Participants...), Priority: entry.Priority,
		Completed: entry.Completed, Version: entry.Version}
}

func entriesFromProto(entries []*stdlv1.Entry) []rest.Entry {
	result := make([]rest.Entry, 0, len(entries))
	for _, entry := range entries {
		if entry != nil {
			result = append(result, entryFromProto(entry))
		}
	}
	return result
}

func etagForVersion(version int64) string {
	return strconv.Quote(strconv.FormatInt(version, 10))
}

func applyBatchCondition(index int, item *stdlv1.WriteItem, version *int64, exists *bool) error {
	item.IfVersion = version
	item.IfExists = deref(exists)
	return writecond.Validate(index, item.TaskId, item.IfVersion, item.IfExists)
}

// Only the canonical positive decimal form returned by etagForVersion is supported.
var versionTag = regexp.MustCompile(`^(W/)?"([1-9][0-9]*)"$`)

func (h *Handlers) applyHeaders(ctx context.Context, item *stdlv1.WriteItem, match, none *string) error {
	switch {
	case match != nil && none != nil:
		return status.Error(codes.InvalidArgument, "give at most one of If-Match and If-None-Match")
	case none != nil:
		if strings.Trim(*none, " \t") != "*" {
			return status.Error(codes.InvalidArgument, "If-None-Match must be *")
		}
		item.IfVersion = ptr(int64(0))
		return nil
	case match == nil:
		return nil
	}
	raw := strings.Trim(*match, " \t")
	if raw == "*" {
		item.IfExists = true
		return nil
	}
	parts := versionTag.FindStringSubmatch(raw)
	if parts == nil {
		return status.Error(codes.InvalidArgument, "If-Match must be * or a quoted positive decimal version")
	}
	version, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return status.Error(codes.InvalidArgument, "If-Match version exceeds int64")
	}
	if parts[1] != "" {
		// A weak tag can never match. Read solely to report the current version.
		entry, err := h.readTask(ctx, item.TaskId)
		if err != nil && status.Code(err) != codes.NotFound {
			return err
		}
		return writecond.Failed(0, item.TaskId, "If-Match "+raw, entry.GetVersion())
	}
	item.IfVersion = &version
	return nil
}

func ptr[T any](value T) *T { return &value }

func deref[T any](value *T) T {
	if value == nil {
		var zero T
		return zero
	}
	return *value
}

func httpStatusFromGRPC(err error) int {
	switch status.Code(err) {
	case codes.NotFound:
		return http.StatusNotFound
	case codes.InvalidArgument:
		return http.StatusBadRequest
	case codes.FailedPrecondition:
		return http.StatusPreconditionFailed
	case codes.Unimplemented:
		return http.StatusNotImplemented
	case codes.Unavailable:
		return http.StatusServiceUnavailable
	case codes.DeadlineExceeded:
		return http.StatusGatewayTimeout
	case codes.PermissionDenied:
		return http.StatusForbidden
	case codes.Unauthenticated:
		return http.StatusUnauthorized
	default:
		if errors.Is(err, context.DeadlineExceeded) {
			return http.StatusGatewayTimeout
		}
		return http.StatusInternalServerError
	}
}

func errorMessage(err error) string {
	if grpcStatus, ok := status.FromError(err); ok {
		return grpcStatus.Message()
	}
	return err.Error()
}

func writeProblem(w http.ResponseWriter, code int, detail string, current *int64) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(rest.Problem{
		Title:   http.StatusText(code),
		Status:  code,
		Detail:  &detail,
		Current: current,
	})
}
