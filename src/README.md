# Simple To-Do List

Part I of a distributed-systems project: a To-Do REST API backed by an internal
gRPC service. The current gRPC service returns fixed dummy tasks; this project
does not yet persist task changes or implement replicated state.

## What is implemented

- Eight REST operations for reading, creating/replacing, modifying, and
  deleting one or multiple tasks.
- Collection filters for task IDs, participants, priorities, completion state,
  task-ID prefix/range, sorting, result limit, and task-only responses.
- Server-managed task versions and ETags on single-task GET, POST, and PATCH.
- RFC 9457 `application/problem+json` error responses.
- Two internal gRPC methods: server-streaming `Read` and unary batch `Write`.
- Two-node demo: n2 serves REST on port 8081 and forwards its gRPC calls to n1
  on port 50051. The demo labels the HTTP node and shows the gRPC node in dummy
  task descriptions.

The dummy service starts each request with the same three tasks: `alpha`,
`beta`, and `gamma`. Writes and deletes return simulated results; they do not
change the task set for later requests.

New tasks start at version 1. Replacing or patching an existing task advances
its version once, including a patch that changes several fields. POST defaults omitted title and description to empty strings, participants to an empty
list, priority to 5, and completed to false, including on replacement. An empty
object is valid. PATCH creates a missing task at version 1 by applying the mutation to POST defaults.
An absence condition permits creation. Failed conditions return 412. These rules apply to both single and batch writes. Single-task POST accepts the writable fields directly. Single-task PATCH accepts
one action, `modifyFields` or `appendParticipants`. In `modifyFields`, supply
only the fields to change. Supplying `participants` replaces the list, and `[]` clears it. To append,
use the separate `appendParticipants` action with zero to five names. A task holds up to five participants. Submit an edit and an append as
two items in one batch if both are needed. Each batch item carries `task-id`,
its content and any write condition. For example:

```json
{"ops":[{"task-id":"alpha","entryMutables":{"modifyFields":{"title":"Study"}}},{"task-id":"alpha","entryMutables":{"appendParticipants":{"participants":["sam"]}}}]}
```

The server forwards the items in order in one Write RPC. The dummy service
evaluates each against its fixture. Ordered state transitions are part of Part II.

Single-task POST, PATCH, and DELETE accept one optional header:

| Header | Condition |
|---|---|
| `If-Match: "1"` | Match the current version, using its quoted positive decimal ETag. |
| `If-Match: *` | The task exists. |
| `If-None-Match: *` | The task is absent. |

Batch POST and PATCH accept one active condition per item: `ifVersion: 0`
requires absence, a positive `ifVersion` requires that version, and
`ifExists: true` requires existence. Omit both for an unconditional write.
Malformed or conflicting conditions return 400. A valid weak version tag or
an unsatisfied condition returns 412. Its Problem detail identifies the `task-id`,
condition and zero-based operation index. The `current` member is present
when the task exists. Direct gRPC callers receive these details in
`ErrorInfo` with reason `CONDITION_FAILED` and identifier metadata `task_id`. DELETE returns no ETag.

Full responses contain task-id, title, description, participants, priority, completed and version at the top level of each entry. With taskIdsOnly=true, each entry contains only task-id. An empty append still advances the version or creates a missing task at version 1.

Collection reads accept at most one selector: task-id, participant, priority,
prefix, a range (from and/or to), or completed. Repeat task-id, participant,
or priority to match any supplied value. Use completed=true for completed tasks
and completed=false for incomplete tasks. Omit completed to include both.
Sort by task-id (the default), priority or version; prefix the field with a
minus sign for descending order. Ties use ascending task-id. An unknown sort
value returns 400. Sorting, limit and taskIdsOnly can accompany any selector.

## REST API

| Method and path | Behavior | Documented success statuses |
|---|---|---|
| `GET /v1/tasks` | Read a filtered, sorted task list | `200` |
| `POST /v1/tasks` | Set a batch of task bodies | `200` |
| `PATCH /v1/tasks` | Apply a batch of task mutations | `200` |
| `DELETE /v1/tasks?task-id=...` | Delete a batch; missing tasks are ignored | `200` |
| `GET /v1/tasks/{task-id}` | Read one task; returns its version in `ETag` | `200` |
| `POST /v1/tasks/{task-id}` | Create or replace one task | `201` created, `200` replaced |
| `PATCH /v1/tasks/{task-id}` | Modify or create one task | `200` modified, `201` created |
| `DELETE /v1/tasks/{task-id}` | Delete one task; a missing task is a no-op | `204` |

Error responses documented by the OpenAPI contract include `400` for invalid
requests, `404` for a single-task GET of a missing task, and `412` for a failed version
precondition. See `api/openapi.yaml` for request schemas and operation details.

### Example requests

```sh
# Read tasks, optionally filtering and sorting them
curl 'http://localhost:8080/v1/tasks?task-id=alpha&task-id=beta&sort=-task-id'

# Read one task and its ETag
curl -i 'http://localhost:8080/v1/tasks/alpha'

# Create or replace one task
curl -i -X POST 'http://localhost:8080/v1/tasks/demo' \
  -H 'Content-Type: application/json' \
  -d '{"title":"Demo","description":"Example task","participants":["alice"],"priority":2,"completed":false}'

# Modify one task; exactly one mutation action is required
curl -i -X PATCH 'http://localhost:8080/v1/tasks/alpha' \
  -H 'Content-Type: application/json' \
  -d '{"modifyFields":{"title":"Study","completed":true}}'

# Delete one task, optionally checking its version
curl -i -X DELETE 'http://localhost:8080/v1/tasks/alpha' \
  -H 'If-Match: "1"'
```

## Build and run

From `ds_project/src/`, use Go 1.26 or newer, GNU Make, `curl`, and `protoc`
([installation instructions](https://protobuf.dev/installation/)). On Windows,
run these commands in WSL.

```sh
# One-time generator setup
make setup

# Build, start both nodes, and run the status checks
make demo
```

`make check` runs the same two-node checks. The demo needs ports 8080, 8081,
50051, and 50052 available.

To run the nodes manually, use two terminals. Start n1 first:

```sh
make run
```

Then start n2 in the second terminal:

```sh
make run2
```

- n1 serves REST on `http://localhost:8080` and gRPC on `localhost:50051`.
- n2 serves REST on `http://localhost:8081` and forwards its REST requests to
  n1's gRPC service.
- The demo starts and stops its own processes. Do not start `make run` or
  `make run2` separately when running `make demo`.

## API documentation and gRPC inspection

With a node running, open:

- Swagger UI: `http://localhost:8080/docs`
- Swagger Editor: `http://localhost:8080/editor`
- OpenAPI document: `http://localhost:8080/openapi.yaml`

The editor can preview changes, but save the YAML explicitly and regenerate
the REST code afterward. Optional Docker-hosted API tools are available with
`make tools-up` and can be stopped with `make tools-down`.

The gRPC server has reflection enabled. If `grpcurl` is installed:

```sh
grpcurl -plaintext localhost:50051 list
grpcurl -plaintext -d '{"task_id":"alpha"}' \
  localhost:50051 stdl.v1.STDList/Read
grpcurl -plaintext -d '{"prefix":"a"}' \
  localhost:50051 stdl.v1.STDList/Read
grpcurl -plaintext -d '{"ops":[{"taskId":"new","ifVersion":"0","set":{"title":"Study"}},{"taskId":"beta","modifyFields":{"completed":false,"participants":{}}}]}' \
  localhost:50051 stdl.v1.STDList/Write
```

A gRPC `WriteRequest` carries ordered `Op` messages. Each selects one action
(`set`, `modifyFields`, `appendParticipants` or `delete`) and can carry its own
condition. The example creates a task if absent, then clears the participants
and completion flag on the fixture task `beta`. Each `OpResult` corresponds to
the operation at the same position. Rebuild gRPC clients and servers together
when upgrading from milestone `7854a49` because the field numbers and write
message layout changed. Binary snapshots encoded with the old `Entry` also need migration.

## Project layout

| Path | Purpose |
|---|---|
| `api/openapi.yaml` | Client-facing REST API contract |
| `api/oapi-codegen.yaml` | REST code generator configuration |
| `proto/stdl/v1/stdl.proto` | Internal gRPC service and message definitions |
| `internal/httpapi/` | REST-to-gRPC handlers and HTTP error mapping |
| `internal/grpcsvc/` | Part I dummy gRPC implementation |
| `cmd/server/` | Starts one HTTP and one gRPC server per node |
| `etc/demo.sh` | Two-node end-to-end demo and status checks |
| `gen/` | Generated REST and protobuf code; do not edit by hand |

Regenerate generated code with `make gen`; `make build` generates code, runs
`go vet`, and builds the server.
