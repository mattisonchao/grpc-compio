// Command steer is the grpc-go side of the steering interop
// (scripts/interop/steer.sh): a stock grpc-go client that steers calls to
// the slot that owns them, with the code of
// skills/slot-routing/generic-clients.md (the dialer, the pool and the
// interceptor are copied from it unchanged), against grpc-compio's
// interop-steer-server.
//
//	go-steer-client --server_host=localhost --server_port=10000 --slots=4
//	    [--use_tls --ca_file=ca.pem --server_host_override=foo.test.google.fr]
//
// For each key 0..2*slots-1 it checks:
//
//  1. learn: a call on the ordinary connection runs on the key's owner
//     (x-served-slot = key % slots) and carries compio-owner-slot naming
//     that owner, even when it landed there;
//  2. steer: the same call through the pool goes on a connection steered
//     to the owner, runs there and carries no hint, and its :authority is
//     the server's real name, never slot-K;
//  3. wrong slot: a dial steered to a slot past the server's count gets
//     200 with another X-Slot-Id, reported as ErrWrongSlot.
//
// It prints OK and exits 0, or prints FAIL lines and exits 1.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
)

// ---- From generic-clients.md, unchanged. ----

// SteerTo returns a dialer that steers each new connection to slot k.
func SteerTo(k uint32) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		if err := handshake(ctx, conn, addr, k); err != nil {
			conn.Close()
			return nil, err
		}
		return conn, nil
	}
}

// ErrWrongSlot: the server serves the connection on another slot. Stop steering to Want.
type ErrWrongSlot struct{ Want, Got uint32 }

func (e ErrWrongSlot) Error() string {
	return fmt.Sprintf("asked for slot %d, served on slot %d", e.Want, e.Got)
}

func handshake(ctx context.Context, conn net.Conn, addr string, k uint32) error {
	deadline := time.Now().Add(5 * time.Second) // the server's own limit
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	conn.SetDeadline(deadline)
	defer conn.SetDeadline(time.Time{})

	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	target := fmt.Sprintf("slot-%d:%s", k, port)
	if _, err := fmt.Fprintf(conn, "CONNECT %s HTTP/1.1\r\nHost: %s\r\n\r\n", target, target); err != nil {
		return err
	}
	// One byte at a time, never past "\r\n\r\n": what follows is TLS or HTTP/2.
	head, b := make([]byte, 0, 64), make([]byte, 1)
	for !bytes.HasSuffix(head, []byte("\r\n\r\n")) {
		if len(head) == 1024 {
			return fmt.Errorf("CONNECT reply head over 1 KiB")
		}
		if _, err := conn.Read(b); err != nil {
			return fmt.Errorf("reading CONNECT reply: %w", err)
		}
		head = append(head, b[0])
	}
	lines := strings.Split(strings.TrimSuffix(string(head), "\r\n\r\n"), "\r\n")
	if status := strings.Fields(lines[0]); len(status) < 2 || status[1] != "200" {
		return fmt.Errorf("CONNECT slot-%d refused: %q", k, lines[0])
	}
	for _, line := range lines[1:] {
		name, value, ok := strings.Cut(line, ":")
		if !ok || !strings.EqualFold(name, "X-Slot-Id") {
			continue
		}
		got, err := strconv.ParseUint(strings.TrimSpace(value), 10, 32)
		if err == nil && uint32(got) != k {
			return ErrWrongSlot{Want: k, Got: uint32(got)}
		}
	}
	return nil
}

type Pool struct {
	target string
	opts   []grpc.DialOption
	keyOf  func(ctx context.Context, method string) (uint64, bool)

	mu     sync.Mutex
	plain  *grpc.ClientConn
	slots  map[uint32]*grpc.ClientConn
	owners map[uint64]uint32    // key → slot; bound it (an LRU) in production
	down   map[uint32]time.Time // don't steer to these slots until then
}

func NewPool(target string, keyOf func(context.Context, string) (uint64, bool),
	opts ...grpc.DialOption) (*Pool, error) {
	p := &Pool{target: target, opts: opts, keyOf: keyOf,
		slots: map[uint32]*grpc.ClientConn{}, owners: map[uint64]uint32{},
		down: map[uint32]time.Time{}}
	plain, err := grpc.NewClient(target, append(opts,
		grpc.WithChainUnaryInterceptor(p.learn(0, false)))...)
	if err != nil {
		return nil, err
	}
	p.plain = plain
	return p, nil
}

// For returns the connection for a call with this key.
func (p *Pool) For(key uint64) *grpc.ClientConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	k, ok := p.owners[key]
	if !ok || time.Now().Before(p.down[k]) {
		return p.plain
	}
	if cc, ok := p.slots[k]; ok {
		return cc
	}
	dial := SteerTo(k)
	cc, err := grpc.NewClient(p.target, append(p.opts,
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			conn, err := dial(ctx, addr)
			if err != nil {
				p.markDown(k, err)
			}
			return conn, err
		}),
		grpc.WithIdleTimeout(30*time.Second),
		grpc.WithChainUnaryInterceptor(p.learn(k, true)))...)
	if err != nil {
		return p.plain
	}
	p.slots[k] = cc
	return cc
}

func (p *Pool) markDown(k uint32, err error) {
	wait := 30 * time.Second
	var wrong ErrWrongSlot
	if errors.As(err, &wrong) {
		wait = 10 * time.Minute // this server won't serve slot k
	}
	p.mu.Lock()
	p.down[k] = time.Now().Add(wait)
	cc := p.slots[k]
	delete(p.slots, k)
	p.mu.Unlock()
	if cc != nil {
		go cc.Close() // not from inside its own dialer
	}
}

func (p *Pool) learn(k uint32, steered bool) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var header, trailer metadata.MD
		err := invoker(ctx, method, req, reply, cc,
			append(opts, grpc.Header(&header), grpc.Trailer(&trailer))...)
		values := append(header.Get("compio-owner-slot"), trailer.Get("compio-owner-slot")...)
		key, ok := p.keyOf(ctx, method)
		if !ok || len(values) != 1 {
			return err // no hint: the call ran on its owner
		}
		owner, perr := strconv.ParseUint(values[0], 10, 32)
		if perr != nil {
			return err // never fail a call over the hint
		}
		if steered && uint32(owner) == k {
			p.markDown(k, ErrWrongSlot{Want: k})
		}
		p.mu.Lock()
		p.owners[key] = uint32(owner)
		p.mu.Unlock()
		return err
	}
}

// ---- The test. ----

// The interop server routes by x-route-key (the guide's example uses shard-id).
func routeKey(ctx context.Context, _ string) (uint64, bool) {
	md, _ := metadata.FromOutgoingContext(ctx)
	v := md.Get("x-route-key")
	if len(v) != 1 {
		return 0, false
	}
	key, err := strconv.ParseUint(v[0], 10, 64)
	return key, err == nil
}

type result struct {
	served    string
	authority string
	hint      []string
}

func call(cc *grpc.ClientConn, key uint64) (result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "x-route-key", strconv.FormatUint(key, 10))
	var header, trailer metadata.MD
	_, err := testpb.NewTestServiceClient(cc).EmptyCall(ctx, &testpb.Empty{},
		grpc.Header(&header), grpc.Trailer(&trailer))
	first := func(v []string) string {
		if len(v) == 0 {
			return ""
		}
		return v[0]
	}
	return result{
		served:    first(header.Get("x-served-slot")),
		authority: first(header.Get("x-authority")),
		hint:      append(header.Get("compio-owner-slot"), trailer.Get("compio-owner-slot")...),
	}, err
}

func main() {
	host := flag.String("server_host", "localhost", "server host")
	port := flag.Int("server_port", 10000, "server port")
	slots := flag.Int("slots", 4, "the server's slot count")
	useTLS := flag.Bool("use_tls", false, "use TLS")
	caFile := flag.String("ca_file", "", "CA certificate (PEM) for TLS")
	override := flag.String("server_host_override", "", "TLS server name")
	flag.Parse()

	var fails []string
	fail := func(format string, args ...any) { fails = append(fails, fmt.Sprintf(format, args...)) }

	target := net.JoinHostPort(*host, strconv.Itoa(*port))
	creds := insecure.NewCredentials()
	authority := target
	if *useTLS {
		c, err := credentials.NewClientTLSFromFile(*caFile, *override)
		if err != nil {
			fmt.Fprintln(os.Stderr, "FAIL tls:", err)
			os.Exit(1)
		}
		creds = c
		if *override != "" {
			authority = *override
		}
	}
	pool, err := NewPool(target, routeKey, grpc.WithTransportCredentials(creds))
	if err != nil {
		fmt.Fprintln(os.Stderr, "FAIL pool:", err)
		os.Exit(1)
	}

	n := uint64(*slots)
	hints := 0
	for key := uint64(0); key < 2*n; key++ {
		owner := strconv.FormatUint(key%n, 10)
		// 1. learn, on the ordinary connection.
		r, err := call(pool.plain, key)
		if err != nil {
			fail("key %d: ordinary call: %v", key, err)
			continue
		}
		if r.served != owner {
			fail("key %d: ordinary call ran on slot %q, want the owner %s", key, r.served, owner)
		}
		// Every call on a connection not steered to its owner carries the
		// hint (wire.md), also one that happened to land on its owner.
		if len(r.hint) == 1 && r.hint[0] == owner {
			hints++
		} else {
			fail("key %d: ordinary call's hint %q, want [%s]", key, r.hint, owner)
		}
		// Through the pool: learns the hint (if any) on the ordinary connection.
		if _, err := call(pool.For(key), key); err != nil {
			fail("key %d: learning call: %v", key, err)
			continue
		}
		pool.mu.Lock()
		learned, known := pool.owners[key]
		pool.mu.Unlock()
		if !known {
			fail("key %d: the pool learned no owner", key)
			continue
		}
		if strconv.FormatUint(uint64(learned), 10) != owner {
			fail("key %d: learned slot %d, want %s", key, learned, owner)
		}
		// 2. steer.
		cc := pool.For(key)
		if cc == pool.plain {
			fail("key %d: the pool did not steer (slot %d marked down?)", key, learned)
			continue
		}
		r, err = call(cc, key)
		if err != nil {
			fail("key %d: steered call: %v", key, err)
			continue
		}
		if r.served != owner {
			fail("key %d: steered call ran on slot %q, want %s", key, r.served, owner)
		}
		if len(r.hint) != 0 {
			fail("key %d: steered call carried hint %q (steering didn't take)", key, r.hint)
		}
		if r.authority != authority {
			fail("key %d: steered call's :authority %q, want %q", key, r.authority, authority)
		}
	}

	// 3. wrong slot.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	past := uint32(n) + 5
	conn, err := SteerTo(past)(ctx, target)
	var wrong ErrWrongSlot
	switch {
	case err == nil:
		conn.Close()
		fail("wrong slot: CONNECT slot-%d succeeded with X-Slot-Id %d", past, past)
	case !errors.As(err, &wrong):
		fail("wrong slot: %v, want ErrWrongSlot", err)
	case uint64(wrong.Got) >= n:
		fail("wrong slot: served on slot %d, past the server's %d slots", wrong.Got, n)
	}

	for _, f := range fails {
		fmt.Println("FAIL", f)
	}
	if len(fails) > 0 {
		os.Exit(1)
	}
	fmt.Printf("OK grpc-go steered %d keys over %d slots (tls=%v, %d hints)\n", 2*n, n, *useTLS, hints)
}
