// Health and reflection interop, against grpc-go.
//
// scripts/interop/build-go.sh copies this file into the pinned grpc-go
// checkout and builds it there, so it uses grpc-go's own packages at that
// version.
//
//	introspect client --server_port=P --test_case=CASE
//	introspect server --port=P --health_status=SERVING|NOT_SERVING
//
// As a server it serves grpc-go's interop TestService, its health service
// (the whole server and grpc.testing.TestService at --health_status) and
// reflection v1 and v1alpha. As a client it checks another implementation's
// server, which must serve the same, with grpc.testing.TestService
// SERVING unless the case says otherwise.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health" // also turns on client-side health checking
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/interop"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/reflection"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	reflectionv1alpha "google.golang.org/grpc/reflection/grpc_reflection_v1alpha"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
)

const testService = "grpc.testing.TestService"

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: introspect client|server [flags]")
	}
	switch os.Args[1] {
	case "client":
		client(os.Args[2:])
	case "server":
		server(os.Args[2:])
	default:
		log.Fatalf("unknown mode %q", os.Args[1])
	}
}

func server(args []string) {
	flags := flag.NewFlagSet("server", flag.ExitOnError)
	port := flags.Int("port", 10000, "port")
	healthStatus := flags.String("health_status", "SERVING", "status of the whole server and of "+testService)
	flags.Parse(args)
	value, ok := healthpb.HealthCheckResponse_ServingStatus_value[*healthStatus]
	if !ok {
		log.Fatalf("unknown --health_status %q", *healthStatus)
	}
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatal(err)
	}
	s := grpc.NewServer()
	testpb.RegisterTestServiceServer(s, interop.NewTestServer())
	h := health.NewServer()
	st := healthpb.HealthCheckResponse_ServingStatus(value)
	h.SetServingStatus("", st)
	h.SetServingStatus(testService, st)
	healthpb.RegisterHealthServer(s, h)
	reflection.Register(s)
	log.Printf("introspect server on :%d, health %s", *port, st)
	log.Fatal(s.Serve(lis))
}

func client(args []string) {
	flags := flag.NewFlagSet("client", flag.ExitOnError)
	host := flags.String("server_host", "localhost", "server host")
	port := flags.Int("server_port", 10000, "server port")
	testCase := flags.String("test_case", "", "case to run")
	flags.Parse(args)
	addr := fmt.Sprintf("%s:%d", *host, *port)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	run := map[string]func(context.Context, string) error{
		"health_check":              healthCheck,
		"health_watch":              healthWatch,
		"health_list":               healthList,
		"reflection_v1":             reflectionV1,
		"reflection_v1alpha":        reflectionV1alpha,
		"client_health_serving":     func(ctx context.Context, addr string) error { return clientHealth(ctx, addr, true) },
		"client_health_not_serving": func(ctx context.Context, addr string) error { return clientHealth(ctx, addr, false) },
	}[*testCase]
	if run == nil {
		log.Fatalf("unknown --test_case %q", *testCase)
	}
	if err := run(ctx, addr); err != nil {
		log.Fatalf("%s: FAILED: %v", *testCase, err)
	}
	log.Printf("%s: passed", *testCase)
}

func dial(addr string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
}

func healthCheck(ctx context.Context, addr string) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	c := healthpb.NewHealthClient(conn)
	for _, name := range []string{"", testService} {
		resp, err := c.Check(ctx, &healthpb.HealthCheckRequest{Service: name})
		if err != nil {
			return fmt.Errorf("Check(%q): %v", name, err)
		}
		if resp.Status != healthpb.HealthCheckResponse_SERVING {
			return fmt.Errorf("Check(%q) = %v, want SERVING", name, resp.Status)
		}
	}
	_, err = c.Check(ctx, &healthpb.HealthCheckRequest{Service: "no.such.Service"})
	if status.Code(err) != codes.NotFound {
		return fmt.Errorf("Check of an unknown service: %v, want NOT_FOUND", err)
	}
	return nil
}

func healthWatch(ctx context.Context, addr string) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	c := healthpb.NewHealthClient(conn)
	watch := func(name string, want healthpb.HealthCheckResponse_ServingStatus) error {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stream, err := c.Watch(ctx, &healthpb.HealthCheckRequest{Service: name})
		if err != nil {
			return err
		}
		resp, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("Watch(%q): %v", name, err)
		}
		if resp.Status != want {
			return fmt.Errorf("Watch(%q) first = %v, want %v", name, resp.Status, want)
		}
		return nil
	}
	if err := watch(testService, healthpb.HealthCheckResponse_SERVING); err != nil {
		return err
	}
	// An unknown service is SERVICE_UNKNOWN, and the stream stays open.
	return watch("no.such.Service", healthpb.HealthCheckResponse_SERVICE_UNKNOWN)
}

func healthList(ctx context.Context, addr string) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	resp, err := healthpb.NewHealthClient(conn).List(ctx, &healthpb.HealthListRequest{})
	if err != nil {
		return err
	}
	got, ok := resp.Statuses[testService]
	if !ok || got.Status != healthpb.HealthCheckResponse_SERVING {
		return fmt.Errorf("List = %v, want %s SERVING", resp.Statuses, testService)
	}
	return nil
}

// reflects runs one reflection stream: lists the services, then fetches the
// file that defines the test service and every file it imports.
func reflects(
	list func() ([]string, error),
	fileContaining func(symbol string) ([][]byte, error),
	fileByName func(name string) ([][]byte, error),
) error {
	services, err := list()
	if err != nil {
		return fmt.Errorf("list services: %v", err)
	}
	for _, want := range []string{testService, "grpc.health.v1.Health"} {
		if !slices.Contains(services, want) {
			return fmt.Errorf("list services = %v, missing %s", services, want)
		}
	}
	files, err := fileContaining(testService)
	if err != nil {
		return fmt.Errorf("file containing %s: %v", testService, err)
	}
	seen := map[string]bool{}
	var defines bool
	var deps []string
	for _, raw := range files {
		var fd descriptorpb.FileDescriptorProto
		if err := proto.Unmarshal(raw, &fd); err != nil {
			return err
		}
		seen[fd.GetName()] = true
		deps = append(deps, fd.GetDependency()...)
		for _, svc := range fd.GetService() {
			if fd.GetPackage()+"."+svc.GetName() == testService {
				defines = slices.ContainsFunc(svc.GetMethod(), func(m *descriptorpb.MethodDescriptorProto) bool {
					return m.GetName() == "UnaryCall"
				})
			}
		}
	}
	if !defines {
		return fmt.Errorf("no file defines %s.UnaryCall", testService)
	}
	for _, dep := range deps {
		if seen[dep] {
			continue
		}
		if _, err := fileByName(dep); err != nil {
			return fmt.Errorf("file %s: %v", dep, err)
		}
	}
	if _, err := fileContaining("no.such.Symbol"); status.Code(err) != codes.NotFound {
		return fmt.Errorf("unknown symbol: %v, want NOT_FOUND", err)
	}
	return nil
}

func reflectionV1(ctx context.Context, addr string) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	stream, err := reflectionv1.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		return err
	}
	ask := func(req *reflectionv1.ServerReflectionRequest) (*reflectionv1.ServerReflectionResponse, error) {
		if err := stream.Send(req); err != nil {
			return nil, err
		}
		resp, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		if e := resp.GetErrorResponse(); e != nil {
			return nil, status.Error(codes.Code(e.ErrorCode), e.ErrorMessage)
		}
		return resp, nil
	}
	return reflects(
		func() ([]string, error) {
			resp, err := ask(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_ListServices{}})
			if err != nil {
				return nil, err
			}
			var names []string
			for _, s := range resp.GetListServicesResponse().GetService() {
				names = append(names, s.GetName())
			}
			return names, nil
		},
		func(symbol string) ([][]byte, error) {
			resp, err := ask(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: symbol}})
			if err != nil {
				return nil, err
			}
			return resp.GetFileDescriptorResponse().GetFileDescriptorProto(), nil
		},
		func(name string) ([][]byte, error) {
			resp, err := ask(&reflectionv1.ServerReflectionRequest{MessageRequest: &reflectionv1.ServerReflectionRequest_FileByFilename{FileByFilename: name}})
			if err != nil {
				return nil, err
			}
			return resp.GetFileDescriptorResponse().GetFileDescriptorProto(), nil
		},
	)
}

func reflectionV1alpha(ctx context.Context, addr string) error {
	conn, err := dial(addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	stream, err := reflectionv1alpha.NewServerReflectionClient(conn).ServerReflectionInfo(ctx)
	if err != nil {
		return err
	}
	ask := func(req *reflectionv1alpha.ServerReflectionRequest) (*reflectionv1alpha.ServerReflectionResponse, error) {
		if err := stream.Send(req); err != nil {
			return nil, err
		}
		resp, err := stream.Recv()
		if err != nil {
			return nil, err
		}
		if e := resp.GetErrorResponse(); e != nil {
			return nil, status.Error(codes.Code(e.ErrorCode), e.ErrorMessage)
		}
		return resp, nil
	}
	return reflects(
		func() ([]string, error) {
			resp, err := ask(&reflectionv1alpha.ServerReflectionRequest{MessageRequest: &reflectionv1alpha.ServerReflectionRequest_ListServices{}})
			if err != nil {
				return nil, err
			}
			var names []string
			for _, s := range resp.GetListServicesResponse().GetService() {
				names = append(names, s.GetName())
			}
			return names, nil
		},
		func(symbol string) ([][]byte, error) {
			resp, err := ask(&reflectionv1alpha.ServerReflectionRequest{MessageRequest: &reflectionv1alpha.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: symbol}})
			if err != nil {
				return nil, err
			}
			return resp.GetFileDescriptorResponse().GetFileDescriptorProto(), nil
		},
		func(name string) ([][]byte, error) {
			resp, err := ask(&reflectionv1alpha.ServerReflectionRequest{MessageRequest: &reflectionv1alpha.ServerReflectionRequest_FileByFilename{FileByFilename: name}})
			if err != nil {
				return nil, err
			}
			return resp.GetFileDescriptorResponse().GetFileDescriptorProto(), nil
		},
	)
}

// clientHealth checks grpc-go's client-side health checking (gRFC A17)
// against the server: with round_robin and healthCheckConfig, a call goes
// through when the server reports the test service SERVING, and fails
// UNAVAILABLE when it doesn't.
func clientHealth(ctx context.Context, addr string, serving bool) error {
	config := fmt.Sprintf(`{"loadBalancingConfig": [{"round_robin": {}}], "healthCheckConfig": {"serviceName": %q}}`, testService)
	conn, err := dial(addr, grpc.WithDefaultServiceConfig(config))
	if err != nil {
		return err
	}
	defer conn.Close()
	c := testpb.NewTestServiceClient(conn)
	callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err = c.EmptyCall(callCtx, &testpb.Empty{})
	if serving {
		return err
	}
	if code := status.Code(err); code != codes.Unavailable && code != codes.DeadlineExceeded {
		return fmt.Errorf("a call to an unhealthy server: %v, want UNAVAILABLE", err)
	}
	return nil
}

