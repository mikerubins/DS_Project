#!/usr/bin/env sh
# Run a stateful sequence through both REST listeners and one gRPC backend.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"

LOG_DIR="${TMPDIR:-/tmp}/stdl-demo-$$"
mkdir "$LOG_DIR"
N1_LOG="$LOG_DIR/n1.log"
N2_LOG="$LOG_DIR/n2.log"
BODY="$LOG_DIR/response.json"
P1=
P2=
writers=
N1=http://localhost:8080
N2=http://localhost:8081

stop_process() {
  process_id=$1
  if [ -n "$process_id" ]; then
    kill "$process_id" 2>/dev/null || true
    wait "$process_id" 2>/dev/null || true
  fi
}

cleanup() {
  status=$?
  trap - EXIT INT TERM
  for pid in $writers; do stop_process "$pid"; done
  stop_process "$P2"
  stop_process "$P1"
  if [ "$status" -eq 0 ]; then
    rm -f "$N1_LOG" "$N2_LOG" "$BODY"
    rmdir "$LOG_DIR" 2>/dev/null || true
  else
    echo "Demo logs kept in $LOG_DIR"
  fi
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

wait_for_server() {
  name=$1
  process_id=$2
  url=$3
  log_file=$4

  attempt=0
  while [ "$attempt" -lt 50 ]; do
    if ! kill -0 "$process_id" 2>/dev/null; then
      echo "$name exited before becoming ready:"
      cat "$log_file"
      return 1
    fi
    if grep -q 'REST listening' "$log_file" && curl -fs --max-time 2 -o /dev/null "$url/v1/tasks"; then
      echo "$name ready at $url"
      return 0
    fi
    sleep 0.2
    attempt=$((attempt + 1))
  done

  echo "Timed out waiting for $name at $url:"
  cat "$log_file"
  return 1
}

echo "Building the server..."
make -f Makefile build

echo "Starting n1 on :8080 and n2 on :8081 (forwarding to n1)..."
./bin/server -id n1 -http :8080 -grpc :50051 -snapshot etc/sample-snapshot.txtpb >"$N1_LOG" 2>&1 &
P1=$!
wait_for_server n1 "$P1" "$N1" "$N1_LOG"

./bin/server -id n2 -http :8081 -grpc :50052 -target localhost:50051 >"$N2_LOG" 2>&1 &
P2=$!
wait_for_server n2 "$P2" "$N2" "$N2_LOG"

JSON='Content-Type: application/json'

body_has() {
  if ! grep -Fq "$1" "$BODY"; then
    echo "Expected $1 in response:"
    cat "$BODY"
    exit 1
  fi
}

# expect <base-url> <status> <method> <path> [curl arguments...]
expect() {
  base=$1
  want=$2
  method=$3
  path=$4
  shift 4
  got=$(curl -sS --max-time 10 -o "$BODY" -w '%{http_code}' -X "$method" "$base$path" "$@")
  printf '%s %-6s %s\n' "$got" "$method" "$base$path"
  if [ "$got" != "$want" ]; then
    echo "Expected HTTP $want"
    cat "$BODY"
    exit 1
  fi
  if [ "$want" -ge 400 ]; then
    body_has "\"status\":$want"
  fi
}

echo "Read the sample snapshot through both listeners"
expect "$N1" 200 GET /v1/tasks/alpha
body_has '"title":"Prepare demo"'
body_has '"version":2}'
expect "$N2" 200 GET '/v1/tasks?completed=false&sort=-priority&taskIdsOnly=true'
body_has '{"entries":[{"task-id":"gamma"},{"task-id":"alpha"}]}'
# The two version-1 tasks tie. The limit must exclude alpha at version 2.
expect "$N1" 200 GET '/v1/tasks?sort=version&limit=2&taskIdsOnly=true'
body_has '{"entries":[{"task-id":"beta"},{"task-id":"gamma"}]}'
expect "$N2" 200 GET '/v1/tasks?participant=alice&taskIdsOnly=true'
body_has '{"entries":[{"task-id":"alpha"}]}'
expect "$N1" 400 GET '/v1/tasks?priority=6'
expect "$N2" 400 GET '/v1/tasks?completed=true&participant=alice'
expect "$N1" 400 GET '/v1/tasks?sort=unknown'

echo "Create, modify, replace and delete the same task across nodes"
expect "$N1" 404 GET /v1/tasks/missing
expect "$N1" 201 POST /v1/tasks/missing -H "$JSON" -H 'If-None-Match: *' -d '{"title":"Created"}'
expect "$N2" 200 GET /v1/tasks/missing
body_has '"title":"Created"'
body_has '"version":1}'
expect "$N2" 200 PATCH /v1/tasks/missing -H "$JSON" -H 'If-Match: "1"' \
  -d '{"modifyFields":{"title":"Edited","completed":true}}'
expect "$N1" 200 GET /v1/tasks/missing
body_has '"title":"Edited"'
body_has '"version":2}'
expect "$N2" 412 PATCH /v1/tasks/missing -H "$JSON" -H 'If-Match: "1"' \
  -d '{"modifyFields":{"title":"Stale"}}'
body_has '"current":2'
expect "$N1" 200 GET /v1/tasks/missing
body_has '"title":"Edited"'
body_has '"completed":true,"version":2}'
expect "$N1" 412 POST /v1/tasks/missing -H "$JSON" -H 'If-None-Match: *' -d '{}'
expect "$N1" 400 POST /v1/tasks/missing -H "$JSON" -d '{"priority":6}'
expect "$N2" 400 PATCH /v1/tasks/missing -H "$JSON" -d '{}'
expect "$N1" 200 POST /v1/tasks/missing -H "$JSON" -H 'If-Match: "2"' -d '{}'
body_has '"version":3}'
expect "$N1" 400 DELETE /v1/tasks/missing -H 'If-Match: invalid'
expect "$N2" 412 DELETE /v1/tasks/missing -H 'If-Match: "2"'
expect "$N2" 204 DELETE /v1/tasks/missing -H 'If-Match: "3"'
expect "$N1" 404 GET /v1/tasks/missing
expect "$N2" 201 PATCH /v1/tasks/missing -H "$JSON" -H 'If-None-Match: *' \
  -d '{"modifyFields":{"participants":[]}}'
body_has '"version":1}'

echo "Check ordered batches and rollback on a failed second condition"
expect "$N1" 200 POST /v1/tasks -H "$JSON" \
  -d '{"entries":[{"task-id":"batch","ifVersion":0,"entryBody":{}},{"task-id":"alpha","ifExists":true,"entryBody":{"title":"Demo"}}]}'
expect "$N2" 200 PATCH /v1/tasks -H "$JSON" \
  -d '{"ops":[{"task-id":"batch","ifVersion":1,"entryMutables":{"modifyFields":{"title":"Study"}}},{"task-id":"batch","ifVersion":2,"entryMutables":{"appendParticipants":{"participants":["sam"]}}}]}'
expect "$N1" 400 POST /v1/tasks -H "$JSON" -d '{bad json'
expect "$N2" 400 PATCH /v1/tasks -H "$JSON" -d '{"ops":[{"task-id":"batch","entryMutables":{}}]}'
expect "$N1" 412 POST /v1/tasks -H "$JSON" \
  -d '{"entries":[{"task-id":"rolled-back","entryBody":{}},{"task-id":"batch","ifVersion":99,"entryBody":{}}]}'
body_has '"current":3'
expect "$N2" 404 GET /v1/tasks/rolled-back
expect "$N2" 412 PATCH /v1/tasks -H "$JSON" \
  -d '{"ops":[{"task-id":"batch","entryMutables":{"modifyFields":{"title":"Rejected"}}},{"task-id":"alpha","ifVersion":99,"entryMutables":{"modifyFields":{"completed":true}}}]}'
expect "$N1" 200 GET /v1/tasks/batch
body_has '"title":"Study"'
body_has '"participants":["sam"]'
body_has '"version":3}'
expect "$N1" 400 DELETE /v1/tasks
expect "$N2" 200 DELETE '/v1/tasks?task-id=batch&task-id=missing'
body_has '"deleted":2'
expect "$N1" 200 GET '/v1/tasks?task-id=batch&task-id=missing'
body_has '"entries":[]'

echo "Run 40 simultaneous updates through the two listeners"
expect "$N1" 201 POST /v1/tasks/counter -H "$JSON" -d '{"participants":["sam"],"priority":2}'
update() {
  # Each background process needs its own response file and a distinct write.
  BODY="$LOG_DIR/write-$2.json"
  expect "$1" 200 PATCH /v1/tasks/counter -H "$JSON" \
    -d "{\"modifyFields\":{\"title\":\"writer-$2\"}}"
  body_has "\"title\":\"writer-$2\""
  rm -f "$BODY"
}
i=0
while [ "$i" -lt 40 ]; do
  for node in "$N1" "$N2"; do
    i=$((i + 1))
    update "$node" "$i" &
    writers="$writers $!"
  done
done
failed=0
for pid in $writers; do
  wait "$pid" || failed=1
done
writers=
if [ "$failed" -ne 0 ]; then
  echo "A concurrent write failed"
  exit 1
fi
for node in "$N1" "$N2"; do
  expect "$node" 200 GET /v1/tasks/counter
  body_has '"task-id":"counter","title":"writer-'
  body_has '"description":"","participants":["sam"],"priority":2,"completed":false,"version":41}'
done

echo "Stop n1 and check that n2 reports the unavailable backend"
stop_process "$P1"
P1=
expect "$N2" 503 GET /v1/tasks
expect "$N2" 503 GET /v1/tasks/alpha
echo "All stateful checks passed on :8080 and :8081."
