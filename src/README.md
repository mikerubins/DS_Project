# Simple To-Do List

Part II of the distributed systems project. Each server process runs an
in-memory To-Do List state machine. The REST handlers call the internal
gRPC service, which submits one command per RPC to a shared executor.
One goroutine owns the state and applies commands sequentially.

## What is implemented

- Eight REST operations for reading, creating/replacing, modifying, and
  deleting one or multiple tasks.
- Collection filters for task IDs, participants, priorities, completion state,
  task-ID prefix/range, sorting, result limit, and task-ID-only responses.
- Server-managed task versions and ETags on single-task GET, POST, and PATCH.
- RFC 9457 `application/problem+json` error responses.
- Server-streaming `Read` and unary batch `Write` on `stdl.v1.STDList`.
- Two REST listeners that access the same tasks by sending RPCs to n1.

Writes and deletes are visible to subsequent reads. Each successful read
streams immutable entries from its execution point followed by a separate
`fin=true` message, even when there are no entries. The handler sends the
stream while the executor is free to run later commands. A queued write may
still execute after cancellation or timeout. Check the current version
before retrying a write.

New tasks start at version 1. Replacing or patching an existing task advances
its version once, including a patch that changes several fields. POST defaults omitted title and description to empty strings, participants to an empty
list, priority to 5, and completed to false, including on replacement. An empty
object is valid. PATCH creates a missing task at version 1 by applying the mutation to POST defaults.
An absence condition permits creation. Failed conditions return 412. These rules apply to both single and batch writes. Single-task POST accepts the writable fields directly. Single-task PATCH accepts
one action, `modifyFields` or `appendParticipants`. In `modifyFields`, supply
only the fields to change. Supplying `participants` replaces the list, and `[]` clears it. To append,
use the separate `appendParticipants` action with zero to five names. A task holds up to five participants.

### Batch requests

`POST /v1/tasks` takes a nonempty `entries` array. Put the task fields and
optional condition alongside `task-id`. An ID alone creates a task with
defaults or resets an existing task to those defaults.

```json
{
  "entries": [
    {"task-id": "alpha", "title": "Study", "priority": 2, "ifExists": true},
    {"task-id": "beta"}
  ]
}
```

`PATCH /v1/tasks` takes a nonempty `ops` array. Each item pairs `task-id`
and any condition with exactly one action. To edit and then append to the
same task, use two items. Only the supplied fields change.

```json
{
  "ops": [
    {"task-id": "alpha", "modifyFields": {"completed": false}, "ifExists": true},
    {"task-id": "alpha", "appendParticipants": {"participants": ["Alice"]}}
  ]
}
```

Unknown batch item fields, including the retired wrappers `entryBody` and
`entryMutables`, return HTTP 400. Use the exact spelling of each condition.
The server forwards the whole batch in one Write RPC. Later items see the
effects of earlier items in order. If any item fails, the entire batch is
discarded. A successful batch returns results in request order.

### Conditional writes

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
requests, `404` for a single-task GET of a missing task, `412` for a failed
precondition and `503` for an unavailable backend or a read ending without
`fin`. See `api/openapi.yaml` for request schemas and operation details.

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

# With the sample snapshot, the preceding PATCH advances alpha from 2 to 3
curl -i -X DELETE 'http://localhost:8080/v1/tasks/alpha' \
  -H 'If-Match: "3"'
```

## Build and run

Use Go 1.26 or newer, GNU Make, `curl`, and `protoc`
([installation instructions](https://protobuf.dev/installation/)). On Windows,
run these commands in WSL. The race detector requires cgo and a C compiler.

From the project root, run `cd src`. Run all commands below in that directory.
Install the generators once with `go install tool` to use the versions recorded
in `go.mod`. The `make setup` target requests the latest generator versions
and installs them, so it can change `go.mod` and `go.sum`.

```sh
# Regenerate bindings, tidy dependencies, run go vet and build bin/server
make build

# Generate bindings and run all packages with the race detector
make test

# Build, start both nodes, exercise the REST API and stop both nodes
make demo
```

`make check` runs the same two-node scenario. It uses ports 8080, 8081,
50051 and 50052. It checks all eight operations, conditional failures,
rollback, 40 concurrent updates to one task and backend unavailability.

To run the nodes manually, use two terminals in `src/`. Start n1 first.

```sh
make run   # Build and start n1 with the sample snapshot
```

Once n1 is listening, start n2 in the second terminal.

```sh
make run2  # Use the existing binary and forward REST requests to n1
```

- n1 serves REST on `http://localhost:8080` and gRPC on `localhost:50051`.
  `make run` loads `etc/sample-snapshot.txtpb` with `alpha`, `beta` and `gamma`.
- n2 serves REST on `http://localhost:8081`. The flag `-target localhost:50051`
  sends every REST operation to n1. Direct gRPC calls to n2 on port 50052
  access its own independent, initially empty state. There is no replication,
  synchronization or automatic failover.
- The demo starts and stops its own processes. Do not start `make run` or
  `make run2` separately when running `make demo`.

Running `./bin/server` without `-snapshot` starts empty. Use `make run RUNFLAGS=`
for the same startup mode or `make run RUNFLAGS='-snapshot /path/to/file.txtpb'`
to load a different protobuf text-format `Snapshot`. The file must contain
`state` (use `state {}` for an empty snapshot). Each key must match a nonempty
task ID, with a positive version, priority 1–5 and at most five participants.
Missing, malformed or invalid snapshots stop startup. Part II ignores the
`applied` log position. Changes live in memory only. Restarting reloads the
chosen initial state and never writes back to the snapshot.

## API documentation and gRPC inspection

With a node running, open:

- Swagger UI: `http://localhost:8080/docs`
- Swagger Editor: `http://localhost:8080/editor`
- OpenAPI document: `http://localhost:8080/openapi.yaml`

The editor can preview changes, but save the YAML explicitly and regenerate
the REST code afterward. Optional Docker-hosted API tools are available with
`make tools-up` and can be stopped with `make tools-down`.

The gRPC server has reflection enabled. The RPC paths are
`/stdl.v1.STDList/Read` and `/stdl.v1.STDList/Write`.
Regenerate and deploy gRPC clients with the server. REST URLs are unchanged.
If `grpcurl` is installed, try the following commands.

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
and completion flag on the sample task `beta`. Each `OpResult` corresponds to
the operation at the same position.

## Project layout

| Path | Purpose |
|---|---|
| `api/openapi.yaml` | Client-facing REST API contract |
| `api/oapi-codegen.yaml` | REST code generator configuration |
| `proto/stdl/v1/stdl.proto` | Internal gRPC service and message definitions |
| `internal/httpapi/` | REST-to-gRPC handlers and HTTP error mapping |
| `proto/stdl/v1/sm.proto` | Command, result, state and snapshot definitions |
| `internal/grpcsvc/` | RPC validation, conversion, submission and streaming |
| `internal/mutation/` | Shared task validation, defaults and mutation helpers |
| `internal/writecond/` | Write conditions and structured precondition failure details |
| `internal/executor/` | Serial command queue and state ownership |
| `internal/sm/` | Deterministic execution, atomic batches and snapshots |
| `cmd/server/` | Loads the initial state and manages the executor, HTTP and gRPC servers |
| `etc/demo.sh` | Two-node end-to-end demo and status checks |
| `gen/` | Generated REST and protobuf code; do not edit by hand |

Regenerate generated code with `make gen`; `make build` generates code, runs
`go vet`, and builds the server.
