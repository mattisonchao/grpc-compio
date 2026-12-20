// Command connect-h3 is a gRPC interop client and server over HTTP/3, built
// on connect-go (connectrpc.com/connect, speaking the gRPC protocol) and
// quic-go's HTTP/3. scripts/interop/http3.sh runs it against grpc-compio in
// both directions: grpc-go and gRPC C++ have no HTTP/3, so connect-go is the
// second HTTP/3 gRPC implementation of the interop, next to grpc-dotnet.
//
//	connect-h3 server --port=PORT [--use_tls=true --test_certs_dir=DIR]
//	connect-h3 client --server_host=H --server_port=P --test_case=CASE
//	    [--use_tls=true --use_test_ca=true --test_certs_dir=DIR
//	     --server_host_override=NAME] [--use_http3=true]
//
// The flags follow gRPC's interop client and server. The server always
// serves HTTP/3 over TLS (UDP, on --port), with gRPC's test certificate
// (server1.pem, server1.key); the client always calls over HTTP/3, trusting
// ca.pem. The messages are grpc-go's generated grpc.testing types; the
// cases follow gRPC's interop-test-descriptions.md:
//
//	empty_unary large_unary client_streaming server_streaming ping_pong
//	empty_stream custom_metadata status_code_and_message
//	special_status_message unimplemented_method unimplemented_service
//	cancel_after_begin cancel_after_first_response timeout_on_sleeping_server
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"connectrpc.com/connect"
	"github.com/quic-go/quic-go/http3"
	testpb "google.golang.org/grpc/interop/grpc_testing"
)

const service = "/grpc.testing.TestService/"

const (
	echoInitial  = "x-grpc-test-echo-initial"
	echoTrailing = "x-grpc-test-echo-trailing-bin"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: connect-h3 server|client [flags]")
		os.Exit(2)
	}
	mode := os.Args[1]
	fs := flag.NewFlagSet(mode, flag.ExitOnError)
	port := fs.Int("port", 10000, "server: the UDP port")
	host := fs.String("server_host", "localhost", "client: server host")
	serverPort := fs.Int("server_port", 10000, "client: server port")
	testCase := fs.String("test_case", "empty_unary", "client: the case")
	useTLS := fs.Bool("use_tls", true, "TLS (always on: HTTP/3 needs it)")
	fs.Bool("use_test_ca", true, "client: trust the test CA (always on)")
	fs.Bool("use_http3", true, "client: HTTP/3 (always on)")
	certs := fs.String("test_certs_dir", "", "the test certificates (ca.pem, server1.pem, server1.key)")
	override := fs.String("server_host_override", "foo.test.google.fr", "client: the TLS server name")
	fs.Parse(os.Args[2:])
	_ = useTLS
	if *certs == "" {
		fmt.Fprintln(os.Stderr, "--test_certs_dir is required")
		os.Exit(2)
	}
	var err error
	switch mode {
	case "server":
		err = serve(*port, *certs)
	case "client":
		err = runCase(*host, *serverPort, *certs, *override, *testCase)
		if err == nil {
			fmt.Printf("%s: OK\n", *testCase)
		}
	default:
		err = fmt.Errorf("unknown mode %q", mode)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect-h3 %s: %v\n", mode, err)
		os.Exit(1)
	}
}

// ---- Server ----

func payload(size int32) *testpb.Payload {
	return &testpb.Payload{Type: testpb.PayloadType_COMPRESSABLE, Body: make([]byte, size)}
}

// echo copies the interop echo headers from the request: the initial one to
// the response headers, the trailing one to the trailers.
func echo(req http.Header, header, trailer http.Header) {
	if v := req.Values(echoInitial); len(v) > 0 {
		header[echoInitial] = v
	}
	if v := req.Values(echoTrailing); len(v) > 0 {
		trailer[echoTrailing] = v
	}
}

func statusError(s *testpb.EchoStatus) error {
	if s == nil || s.Code == 0 {
		return nil
	}
	return connect.NewError(connect.Code(s.Code), errors.New(s.Message))
}

// unimplemented answers any other path as gRPC does: a trailers-only
// response with UNIMPLEMENTED.
func unimplemented(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/grpc")
	w.Header().Set("Grpc-Status", strconv.Itoa(int(connect.CodeUnimplemented)))
	w.Header().Set("Grpc-Message", "not implemented: "+r.URL.Path)
	w.WriteHeader(http.StatusOK)
}

func serve(port int, certs string) error {
	mux := http.NewServeMux()
	mux.Handle(service+"EmptyCall", connect.NewUnaryHandler(service+"EmptyCall",
		func(ctx context.Context, r *connect.Request[testpb.Empty]) (*connect.Response[testpb.Empty], error) {
			res := connect.NewResponse(&testpb.Empty{})
			echo(r.Header(), res.Header(), res.Trailer())
			return res, nil
		}))
	mux.Handle(service+"UnaryCall", connect.NewUnaryHandler(service+"UnaryCall",
		func(ctx context.Context, r *connect.Request[testpb.SimpleRequest]) (*connect.Response[testpb.SimpleResponse], error) {
			if err := statusError(r.Msg.ResponseStatus); err != nil {
				var ce *connect.Error
				errors.As(err, &ce)
				echo(r.Header(), ce.Meta(), ce.Meta())
				return nil, err
			}
			res := connect.NewResponse(&testpb.SimpleResponse{Payload: payload(r.Msg.ResponseSize)})
			echo(r.Header(), res.Header(), res.Trailer())
			return res, nil
		}))
	mux.Handle(service+"StreamingOutputCall", connect.NewServerStreamHandler(service+"StreamingOutputCall",
		func(ctx context.Context, r *connect.Request[testpb.StreamingOutputCallRequest], s *connect.ServerStream[testpb.StreamingOutputCallResponse]) error {
			for _, p := range r.Msg.ResponseParameters {
				if p.IntervalUs > 0 {
					time.Sleep(time.Duration(p.IntervalUs) * time.Microsecond)
				}
				if err := s.Send(&testpb.StreamingOutputCallResponse{Payload: payload(p.Size)}); err != nil {
					return err
				}
			}
			return statusError(r.Msg.ResponseStatus)
		}))
	mux.Handle(service+"StreamingInputCall", connect.NewClientStreamHandler(service+"StreamingInputCall",
		func(ctx context.Context, s *connect.ClientStream[testpb.StreamingInputCallRequest]) (*connect.Response[testpb.StreamingInputCallResponse], error) {
			var total int32
			for s.Receive() {
				total += int32(len(s.Msg().GetPayload().GetBody()))
			}
			if err := s.Err(); err != nil {
				return nil, err
			}
			return connect.NewResponse(&testpb.StreamingInputCallResponse{AggregatedPayloadSize: total}), nil
		}))
	mux.Handle(service+"FullDuplexCall", connect.NewBidiStreamHandler(service+"FullDuplexCall",
		func(ctx context.Context, s *connect.BidiStream[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse]) error {
			echo(s.RequestHeader(), s.ResponseHeader(), s.ResponseTrailer())
			for {
				r, err := s.Receive()
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := statusError(r.ResponseStatus); err != nil {
					return err
				}
				for _, p := range r.ResponseParameters {
					if p.IntervalUs > 0 {
						time.Sleep(time.Duration(p.IntervalUs) * time.Microsecond)
					}
					if err := s.Send(&testpb.StreamingOutputCallResponse{Payload: payload(p.Size)}); err != nil {
						return err
					}
				}
			}
		}))
	mux.HandleFunc("/", unimplemented)

	cert, err := tls.LoadX509KeyPair(filepath.Join(certs, "server1.pem"), filepath.Join(certs, "server1.key"))
	if err != nil {
		return err
	}
	server := &http3.Server{
		Addr:      net.JoinHostPort("", strconv.Itoa(port)),
		Handler:   mux,
		TLSConfig: http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{cert}}),
	}
	fmt.Fprintf(os.Stderr, "connect-go HTTP/3 interop server on UDP :%d\n", port)
	return server.ListenAndServe()
}

// ---- Client ----

type client struct {
	http *http.Client
	base string
}

func newClient(host string, port int, certs, override string) (*client, error) {
	ca, err := os.ReadFile(filepath.Join(certs, "ca.pem"))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, fmt.Errorf("no certificate in ca.pem")
	}
	transport := &http3.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: override}}
	return &client{
		http: &http.Client{Transport: transport},
		base: "https://" + net.JoinHostPort(host, strconv.Itoa(port)),
	}, nil
}

func unary[Q, R any](c *client, method string) *connect.Client[Q, R] {
	return connect.NewClient[Q, R](c.http, c.base+service+method, connect.WithGRPC())
}

func wantCode(err error, code connect.Code) error {
	if got := connect.CodeOf(err); got != code {
		return fmt.Errorf("status %v (%v), want %v", got, err, code)
	}
	return nil
}

func wantSize(p *testpb.Payload, size int) error {
	if n := len(p.GetBody()); n != size {
		return fmt.Errorf("payload of %d bytes, want %d", n, size)
	}
	return nil
}

var (
	requestSizes  = []int32{27182, 8, 1828, 45904}
	responseSizes = []int32{31415, 9, 2653, 58979}
)

const specialMessage = "\t\ntest with whitespace\r\nand Unicode BMP ☺ and non-BMP 😈\t\n"

func runCase(host string, port int, certs, override, name string) error {
	c, err := newClient(host, port, certs, override)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	switch name {
	case "empty_unary":
		_, err := unary[testpb.Empty, testpb.Empty](c, "EmptyCall").CallUnary(ctx, connect.NewRequest(&testpb.Empty{}))
		return err
	case "large_unary":
		res, err := unary[testpb.SimpleRequest, testpb.SimpleResponse](c, "UnaryCall").CallUnary(ctx,
			connect.NewRequest(&testpb.SimpleRequest{ResponseSize: 314159, Payload: payload(271828)}))
		if err != nil {
			return err
		}
		return wantSize(res.Msg.Payload, 314159)
	case "client_streaming":
		s := unary[testpb.StreamingInputCallRequest, testpb.StreamingInputCallResponse](c, "StreamingInputCall").CallClientStream(ctx)
		for _, n := range requestSizes {
			if err := s.Send(&testpb.StreamingInputCallRequest{Payload: payload(n)}); err != nil {
				return err
			}
		}
		res, err := s.CloseAndReceive()
		if err != nil {
			return err
		}
		if res.Msg.AggregatedPayloadSize != 74922 {
			return fmt.Errorf("aggregated %d, want 74922", res.Msg.AggregatedPayloadSize)
		}
		return nil
	case "server_streaming":
		req := &testpb.StreamingOutputCallRequest{}
		for _, n := range responseSizes {
			req.ResponseParameters = append(req.ResponseParameters, &testpb.ResponseParameters{Size: n})
		}
		s, err := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "StreamingOutputCall").CallServerStream(ctx, connect.NewRequest(req))
		if err != nil {
			return err
		}
		i := 0
		for s.Receive() {
			if i >= len(responseSizes) {
				return fmt.Errorf("more than %d responses", len(responseSizes))
			}
			if err := wantSize(s.Msg().Payload, int(responseSizes[i])); err != nil {
				return fmt.Errorf("response %d: %w", i, err)
			}
			i++
		}
		if err := s.Err(); err != nil {
			return err
		}
		if i != len(responseSizes) {
			return fmt.Errorf("%d responses, want %d", i, len(responseSizes))
		}
		return nil
	case "ping_pong":
		s := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "FullDuplexCall").CallBidiStream(ctx)
		for i := range requestSizes {
			err := s.Send(&testpb.StreamingOutputCallRequest{
				ResponseParameters: []*testpb.ResponseParameters{{Size: responseSizes[i]}},
				Payload:            payload(requestSizes[i]),
			})
			if err != nil {
				return err
			}
			res, err := s.Receive()
			if err != nil {
				return fmt.Errorf("response %d: %w", i, err)
			}
			if err := wantSize(res.Payload, int(responseSizes[i])); err != nil {
				return fmt.Errorf("response %d: %w", i, err)
			}
		}
		if err := s.CloseRequest(); err != nil {
			return err
		}
		if _, err := s.Receive(); !errors.Is(err, io.EOF) {
			return fmt.Errorf("after the last response: %v, want the end", err)
		}
		return s.CloseResponse()
	case "empty_stream":
		s := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "FullDuplexCall").CallBidiStream(ctx)
		if err := s.CloseRequest(); err != nil {
			return err
		}
		if _, err := s.Receive(); !errors.Is(err, io.EOF) {
			return fmt.Errorf("got %v, want the end of an empty stream", err)
		}
		return s.CloseResponse()
	case "custom_metadata":
		const initial = "test_initial_metadata_value"
		trailing := []byte{0xab, 0xab, 0xab}
		req := connect.NewRequest(&testpb.SimpleRequest{ResponseSize: 314159, Payload: payload(271828)})
		req.Header().Set(echoInitial, initial)
		req.Header().Set(echoTrailing, connect.EncodeBinaryHeader(trailing))
		res, err := unary[testpb.SimpleRequest, testpb.SimpleResponse](c, "UnaryCall").CallUnary(ctx, req)
		if err != nil {
			return err
		}
		if err := checkEcho("unary", res.Header(), res.Trailer(), initial, trailing); err != nil {
			return err
		}
		s := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "FullDuplexCall").CallBidiStream(ctx)
		s.RequestHeader().Set(echoInitial, initial)
		s.RequestHeader().Set(echoTrailing, connect.EncodeBinaryHeader(trailing))
		err = s.Send(&testpb.StreamingOutputCallRequest{
			ResponseParameters: []*testpb.ResponseParameters{{Size: 314159}},
			Payload:            payload(271828),
		})
		if err != nil {
			return err
		}
		if _, err := s.Receive(); err != nil {
			return err
		}
		if err := s.CloseRequest(); err != nil {
			return err
		}
		if _, err := s.Receive(); !errors.Is(err, io.EOF) {
			return fmt.Errorf("full duplex: %v, want the end", err)
		}
		if err := checkEcho("full duplex", s.ResponseHeader(), s.ResponseTrailer(), initial, trailing); err != nil {
			return err
		}
		return s.CloseResponse()
	case "status_code_and_message", "special_status_message":
		message := "test status message"
		if name == "special_status_message" {
			message = specialMessage
		}
		status := &testpb.EchoStatus{Code: 2, Message: message}
		_, err := unary[testpb.SimpleRequest, testpb.SimpleResponse](c, "UnaryCall").CallUnary(ctx,
			connect.NewRequest(&testpb.SimpleRequest{ResponseStatus: status}))
		if err := wantStatus("unary", err, message); err != nil {
			return err
		}
		if name == "special_status_message" {
			return nil
		}
		s := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "FullDuplexCall").CallBidiStream(ctx)
		if err := s.Send(&testpb.StreamingOutputCallRequest{ResponseStatus: status}); err != nil {
			return err
		}
		if err := s.CloseRequest(); err != nil {
			return err
		}
		_, err = s.Receive()
		return wantStatus("full duplex", err, message)
	case "unimplemented_method":
		_, err := unary[testpb.Empty, testpb.Empty](c, "UnimplementedCall").CallUnary(ctx, connect.NewRequest(&testpb.Empty{}))
		return wantCode(err, connect.CodeUnimplemented)
	case "unimplemented_service":
		cl := connect.NewClient[testpb.Empty, testpb.Empty](c.http, c.base+"/grpc.testing.UnimplementedService/UnimplementedCall", connect.WithGRPC())
		_, err := cl.CallUnary(ctx, connect.NewRequest(&testpb.Empty{}))
		return wantCode(err, connect.CodeUnimplemented)
	case "cancel_after_begin":
		cctx, ccancel := context.WithCancel(ctx)
		s := unary[testpb.StreamingInputCallRequest, testpb.StreamingInputCallResponse](c, "StreamingInputCall").CallClientStream(cctx)
		ccancel()
		_, err := s.CloseAndReceive()
		return wantCode(err, connect.CodeCanceled)
	case "cancel_after_first_response":
		cctx, ccancel := context.WithCancel(ctx)
		s := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "FullDuplexCall").CallBidiStream(cctx)
		err := s.Send(&testpb.StreamingOutputCallRequest{
			ResponseParameters: []*testpb.ResponseParameters{{Size: 31415}},
			Payload:            payload(27182),
		})
		if err != nil {
			ccancel()
			return err
		}
		if _, err := s.Receive(); err != nil {
			ccancel()
			return err
		}
		ccancel()
		_, err = s.Receive()
		return wantCode(err, connect.CodeCanceled)
	case "timeout_on_sleeping_server":
		tctx, tcancel := context.WithTimeout(ctx, time.Millisecond)
		defer tcancel()
		s := unary[testpb.StreamingOutputCallRequest, testpb.StreamingOutputCallResponse](c, "FullDuplexCall").CallBidiStream(tctx)
		// The send may fail first, once the deadline has passed.
		_ = s.Send(&testpb.StreamingOutputCallRequest{Payload: payload(27182)})
		_, err := s.Receive()
		return wantCode(err, connect.CodeDeadlineExceeded)
	default:
		return fmt.Errorf("unknown test case %q", name)
	}
}

func checkEcho(what string, header, trailer http.Header, initial string, trailing []byte) error {
	if got := header.Get(echoInitial); got != initial {
		return fmt.Errorf("%s: %s %q, want %q", what, echoInitial, got, initial)
	}
	got, err := connect.DecodeBinaryHeader(trailer.Get(echoTrailing))
	if err != nil || !bytes.Equal(got, trailing) {
		return fmt.Errorf("%s: %s %x (%v), want %x", what, echoTrailing, got, err, trailing)
	}
	return nil
}

func wantStatus(what string, err error, message string) error {
	if connect.CodeOf(err) != connect.CodeUnknown {
		return fmt.Errorf("%s: %v, want UNKNOWN", what, err)
	}
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Message() != message {
		return fmt.Errorf("%s: message %q, want %q", what, strings.TrimSpace(fmt.Sprint(err)), message)
	}
	return nil
}
