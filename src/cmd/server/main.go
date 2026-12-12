// Command server runs one node: a gRPC server (internal API) and an HTTP
// server (client REST API) whose handlers call a gRPC target.
//
//	go run ./cmd/server -id n1 -http :8080 -grpc :50051 -snapshot etc/sample-snapshot.txtpb
//	go run ./cmd/server -id n2 -http :8081 -grpc :50052 -target localhost:50051
//
// The second command shows "forwarding": REST calls to n2 are answered by n1.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	"google.golang.org/protobuf/encoding/prototext"

	"github.com/mikerubins/DS_Project/stdl/api"
	stdlv1 "github.com/mikerubins/DS_Project/stdl/gen/stdl/v1"
	"github.com/mikerubins/DS_Project/stdl/internal/executor"
	"github.com/mikerubins/DS_Project/stdl/internal/grpcsvc"
	"github.com/mikerubins/DS_Project/stdl/internal/httpapi"
	"github.com/mikerubins/DS_Project/stdl/internal/mutation"
	"github.com/mikerubins/DS_Project/stdl/internal/sm"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	id := flag.String("id", "n1", "node id")
	snapshot := flag.String("snapshot", "", "initial Snapshot in protobuf text format (default: empty state)")
	httpAddr := flag.String("http", ":8080", "client REST listen address")
	grpcAddr := flag.String("grpc", ":50051", "internal gRPC listen address")
	target := flag.String("target", "", "gRPC address the REST handlers call (default: this node)")
	corsOrigin := flag.String("cors-origin", "", `allowed CORS origin for browser tools on another port, e.g. "*" (dev only; empty = off)`)
	flag.Parse()

	state, err := initialState(*snapshot)
	if err != nil {
		return fmt.Errorf("[%s] snapshot %q: %w", *id, *snapshot, err)
	}
	log.Printf("[%s] initial tasks: %d (snapshot %q)", *id, len(state.Entries), *snapshot)

	// --- gRPC server (step 4) ----------------------------------------------
	lis, err := net.Listen("tcp", *grpcAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *grpcAddr, err)
	}
	defer lis.Close()
	exec := executor.New(state)
	gs := grpc.NewServer()
	stdlv1.RegisterTodoListServiceServer(gs, grpcsvc.New(exec))
	reflection.Register(gs) // lets you poke the server with grpcurl

	// --- gRPC client used by the REST layer (step 5) -----------------------
	if *target == "" {
		*target = "localhost" + portOf(lis.Addr().String())
	}
	conn, err := grpc.NewClient(*target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("grpc client %s: %w", *target, err)
	}
	defer conn.Close()

	// --- HTTP server (steps 2 + 5) -----------------------------------------
	mux := http.NewServeMux()
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(api.Spec)
	})
	// Swagger UI (API docs + "Try it out"), same origin as the API -> no CORS.
	mux.HandleFunc("GET /docs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(api.DocsHTML)
	})
	// Swagger Editor (edit + preview). It cannot save to disk: File -> Save as YAML.
	mux.HandleFunc("GET /editor", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(api.EditorHTML)
	})
	hs := &http.Server{
		Addr:              *httpAddr,
		Handler:           withCORS(*corsOrigin, httpapi.NewHTTPHandler(stdlv1.NewTodoListServiceClient(conn), mux)),
		ReadHeaderTimeout: 5 * time.Second,
	}
	httpLis, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", *httpAddr, err)
	}
	defer httpLis.Close()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	execDone := make(chan struct{})
	go func() {
		defer close(execDone)
		exec.Run(ctx)
	}()
	serveErr := make(chan error, 2)
	go func() {
		log.Printf("[%s] gRPC listening on %s", *id, lis.Addr())
		if err := gs.Serve(lis); err != nil {
			serveErr <- fmt.Errorf("grpc serve: %w", err)
		}
	}()
	go func() {
		log.Printf("[%s] REST listening on %s -> gRPC %s (docs: /docs, editor: /editor)", *id, httpLis.Addr(), *target)
		if err := hs.Serve(httpLis); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErr <- fmt.Errorf("http serve: %w", err)
		}
	}()

	// --- graceful shutdown -------------------------------------------------
	select {
	case <-ctx.Done():
	case err = <-serveErr:
	}
	stop()
	log.Printf("[%s] shutting down", *id)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// A stalled streaming client must not hold graceful shutdown open forever.
	stopGRPC := context.AfterFunc(shutdownCtx, gs.Stop)
	defer stopGRPC()
	if shutdownErr := hs.Shutdown(shutdownCtx); shutdownErr != nil {
		_ = hs.Close()
	}
	gs.GracefulStop()
	<-execDone
	return err
}

func initialState(path string) (*stdlv1.State, error) {
	if path == "" {
		return sm.NewState(), nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	snap := &stdlv1.Snapshot{}
	if err := prototext.Unmarshal(data, snap); err != nil {
		return nil, fmt.Errorf("decode Snapshot: %w", err)
	}
	if snap.State == nil {
		return nil, errors.New("missing snapshot state")
	}
	for id, entry := range snap.State.Entries {
		if id == "" || entry.GetTaskId() != id {
			return nil, fmt.Errorf("key %q must be nonempty and match task_id %q", id, entry.GetTaskId())
		}
		if entry.Version < 1 {
			return nil, fmt.Errorf("task %q: version must be positive", id)
		}
		if err := mutation.ValidateSet(&stdlv1.SetBody{Priority: &entry.Priority, Participants: entry.Participants}); err != nil {
			return nil, fmt.Errorf("task %q: %w", id, err)
		}
	}
	state, _ := sm.Restore(snap) // Part III will use the applied log position.
	return state, nil
}

// portOf turns ":50051" or "0.0.0.0:50051" into ":50051".
func portOf(addr string) string {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return ":" + port
}

// withCORS lets browser tools served from another origin (e.g. the Swagger
// Editor/UI and Scalar containers on :8090-:8092) call this API. Not needed for /docs,
// which is served from the same origin. An empty origin disables it.
func withCORS(origin string, next http.Handler) http.Handler {
	if origin == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Access-Control-Allow-Origin", origin)
		h.Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
		h.Set("Access-Control-Allow-Headers", "Content-Type, If-Match, If-None-Match")
		h.Set("Access-Control-Expose-Headers", "ETag")
		if r.Method == http.MethodOptions { // preflight
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}
