// Trace propagation interop (gRFC A72), against grpc-go.
//
// scripts/interop/build-go.sh copies this file into the pinned grpc-go
// checkout and builds it there, so it uses that version's OpenTelemetry
// plugin (stats/opentelemetry).
//
//	tracepeer server --port=P [--next=HOST:PORT] --propagator=w3c|bin --spans=FILE
//	tracepeer client --server=HOST:PORT --propagator=w3c|bin --spans=FILE
//
// As a server it serves the interop TestService's UnaryCall: it answers
// itself, or, with --next, makes the same call to that server in the
// incoming call's context and answers with its reply. As a client it makes
// one UnaryCall inside a root span named "interop.root". Both trace with
// grpc-go's OpenTelemetry plugin, carrying context in W3C traceparent
// (w3c) or grpc-trace-bin (bin), and append each finished span to --spans
// as a JSON line: name, kind, trace_id, span_id, parent_span_id, process.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	otelexp "google.golang.org/grpc/experimental/opentelemetry"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/stats/opentelemetry"
)

// fileExporter appends each span to a file as a JSON line.
type fileExporter struct {
	mu sync.Mutex
	f  *os.File
}

func (e *fileExporter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, s := range spans {
		parent := ""
		if s.Parent().IsValid() {
			parent = s.Parent().SpanID().String()
		}
		line, err := json.Marshal(map[string]string{
			"name":           s.Name(),
			"kind":           s.SpanKind().String(),
			"trace_id":       s.SpanContext().TraceID().String(),
			"span_id":        s.SpanContext().SpanID().String(),
			"parent_span_id": parent,
			"process":        "grpc-go",
		})
		if err != nil {
			return err
		}
		if _, err := e.f.Write(append(line, '\n')); err != nil {
			return err
		}
	}
	return e.f.Sync()
}

func (e *fileExporter) Shutdown(context.Context) error { return nil }

func tracing(propagator, spans string) (opentelemetry.Options, *sdktrace.TracerProvider) {
	f, err := os.OpenFile(spans, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		log.Fatalf("spans file: %v", err)
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(sdktrace.NewSimpleSpanProcessor(&fileExporter{f: f})),
	)
	var p propagation.TextMapPropagator
	switch propagator {
	case "w3c":
		p = propagation.TraceContext{}
	case "bin":
		p = opentelemetry.GRPCTraceBinPropagator{}
	default:
		log.Fatalf("unknown --propagator %q (w3c or bin)", propagator)
	}
	return opentelemetry.Options{
		TraceOptions: otelexp.TraceOptions{TracerProvider: provider, TextMapPropagator: p},
	}, provider
}

type server struct {
	testgrpc.UnimplementedTestServiceServer
	next testgrpc.TestServiceClient
}

func (s *server) UnaryCall(ctx context.Context, req *testgrpc.SimpleRequest) (*testgrpc.SimpleResponse, error) {
	if s.next != nil {
		return s.next.UnaryCall(ctx, req)
	}
	return &testgrpc.SimpleResponse{}, nil
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: tracepeer server|client [flags]")
	}
	fs := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	port := fs.Int("port", 0, "server: port to listen on")
	next := fs.String("next", "", "server: relay each call to this server")
	target := fs.String("server", "", "client: server to call")
	propagator := fs.String("propagator", "w3c", "w3c or bin")
	spans := fs.String("spans", "", "file to append the spans to")
	fs.Parse(os.Args[2:])
	if *spans == "" {
		log.Fatal("--spans is required")
	}
	opts, provider := tracing(*propagator, *spans)

	switch os.Args[1] {
	case "server":
		s := &server{}
		if *next != "" {
			conn, err := grpc.NewClient(*next,
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				opentelemetry.DialOption(opts))
			if err != nil {
				log.Fatalf("next: %v", err)
			}
			s.next = testgrpc.NewTestServiceClient(conn)
		}
		lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
		if err != nil {
			log.Fatalf("listen: %v", err)
		}
		g := grpc.NewServer(opentelemetry.ServerOption(opts))
		testgrpc.RegisterTestServiceServer(g, s)
		go func() {
			stop := make(chan os.Signal, 1)
			signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
			<-stop
			g.Stop()
		}()
		if err := g.Serve(lis); err != nil {
			log.Fatalf("serve: %v", err)
		}
		provider.Shutdown(context.Background())
	case "client":
		conn, err := grpc.NewClient(*target,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			opentelemetry.DialOption(opts))
		if err != nil {
			log.Fatalf("dial: %v", err)
		}
		ctx, root := provider.Tracer("interop").Start(context.Background(), "interop.root",
			trace.WithSpanKind(trace.SpanKindInternal))
		_, err = testgrpc.NewTestServiceClient(conn).UnaryCall(ctx, &testgrpc.SimpleRequest{})
		root.End()
		conn.Close()
		provider.Shutdown(context.Background())
		if err != nil {
			log.Fatalf("UnaryCall: %v", err)
		}
	default:
		log.Fatalf("unknown mode %q", os.Args[1])
	}
}
