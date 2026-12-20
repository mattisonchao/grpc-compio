// Rich error details interop (google.rpc.Status in grpc-status-details-bin),
// against grpc-go.
//
// scripts/interop/build-go.sh copies this file into the pinned grpc-go
// checkout and builds it there, so it uses grpc-go's own packages at that
// version.
//
//	richerror client --server_port=P --test_case=rich_error|no_details
//	richerror server --port=P
//
// As a server it fails /grpc.testing.RichError/Fail with INVALID_ARGUMENT
// and one detail of each standard type, then a detail of a type neither side
// knows, and /grpc.testing.RichError/Plain with NOT_FOUND and no details.
// As a client it calls another implementation's server, which must answer
// the same, and checks every detail. grpc-compio's side is
// interop/compio/src/bin/richerror.rs, with the same details.
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	failMethod  = "/grpc.testing.RichError/Fail"
	plainMethod = "/grpc.testing.RichError/Plain"
	message     = "rich error details"
	customType  = "type.googleapis.com/richerror.Custom"
)

var customValue = []byte{1, 2, 3}

// expected is the list of standard details Fail answers with, in order; the
// custom detail follows them.
func expected() []proto.Message {
	return []proto.Message{
		&errdetails.RetryInfo{RetryDelay: &durationpb.Duration{Seconds: 3, Nanos: 5}},
		&errdetails.DebugInfo{StackEntries: []string{"frame one", "frame two"}, Detail: "debug detail"},
		&errdetails.QuotaFailure{Violations: []*errdetails.QuotaFailure_Violation{
			{Subject: "clientip:10.0.0.1", Description: "daily limit"},
		}},
		&errdetails.ErrorInfo{Reason: "API_DISABLED", Domain: "example.com", Metadata: map[string]string{"service": "echo"}},
		&errdetails.PreconditionFailure{Violations: []*errdetails.PreconditionFailure_Violation{
			{Type: "TOS", Subject: "example.com", Description: "terms not accepted"},
		}},
		&errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{
			{Field: "email", Description: "not an address"},
		}},
		&errdetails.RequestInfo{RequestId: "req-1", ServingData: "trace-1"},
		&errdetails.ResourceInfo{ResourceType: "bucket", ResourceName: "b1", Owner: "project:p", Description: "gone"},
		&errdetails.Help{Links: []*errdetails.Help_Link{{Description: "docs", Url: "https://example.com/docs"}}},
		&errdetails.LocalizedMessage{Locale: "en-US", Message: "Try again later."},
	}
}

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: richerror client|server [flags]")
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
	flags.Parse(args)
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatal(err)
	}
	s := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		method, _ := grpc.MethodFromServerStream(stream)
		switch method {
		case failMethod:
			st := &spb.Status{Code: int32(codes.InvalidArgument), Message: message}
			for _, m := range expected() {
				a, err := anypb.New(m)
				if err != nil {
					return err
				}
				st.Details = append(st.Details, a)
			}
			st.Details = append(st.Details, &anypb.Any{TypeUrl: customType, Value: customValue})
			return status.FromProto(st).Err()
		case plainMethod:
			return status.Error(codes.NotFound, "no details")
		default:
			return status.Errorf(codes.Unimplemented, "no method %s", method)
		}
	}))
	log.Printf("richerror server on :%d", *port)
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
		"rich_error": richError,
		"no_details": noDetails,
	}[*testCase]
	if run == nil {
		log.Fatalf("unknown --test_case %q", *testCase)
	}
	if err := run(ctx, addr); err != nil {
		log.Fatalf("%s: FAILED: %v", *testCase, err)
	}
	log.Printf("%s: passed", *testCase)
}

// call invokes method and returns its status, which must be an error.
func call(ctx context.Context, addr, method string) (*status.Status, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	err = conn.Invoke(ctx, method, &emptypb.Empty{}, &emptypb.Empty{})
	if err == nil {
		return nil, fmt.Errorf("%s succeeded; want an error", method)
	}
	return status.Convert(err), nil
}

func richError(ctx context.Context, addr string) error {
	st, err := call(ctx, addr, failMethod)
	if err != nil {
		return err
	}
	// grpc-go itself fails the call INTERNAL when the google.rpc.Status's
	// code differs from grpc-status, so this also checks they match.
	if st.Code() != codes.InvalidArgument || st.Message() != message {
		return fmt.Errorf("got %v %q", st.Code(), st.Message())
	}
	details := st.Proto().GetDetails()
	want := expected()
	if len(details) != len(want)+1 {
		return fmt.Errorf("got %d details, want %d", len(details), len(want)+1)
	}
	for i, m := range want {
		got, err := details[i].UnmarshalNew()
		if err != nil {
			return fmt.Errorf("detail %d (%s): %v", i, details[i].GetTypeUrl(), err)
		}
		if !proto.Equal(got, m) {
			return fmt.Errorf("detail %d: got %v, want %v", i, got, m)
		}
	}
	last := details[len(want)]
	if last.GetTypeUrl() != customType || !bytes.Equal(last.GetValue(), customValue) {
		return fmt.Errorf("custom detail: got %s %v", last.GetTypeUrl(), last.GetValue())
	}
	return nil
}

func noDetails(ctx context.Context, addr string) error {
	st, err := call(ctx, addr, plainMethod)
	if err != nil {
		return err
	}
	if st.Code() != codes.NotFound {
		return fmt.Errorf("got %v %q", st.Code(), st.Message())
	}
	if n := len(st.Details()); n != 0 {
		return fmt.Errorf("got %d details, want none", n)
	}
	return nil
}
