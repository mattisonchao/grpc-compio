# Steering stock gRPC clients to a slot

How a Go, Java or Node client, using its stock gRPC library, sends each call to the grpc-compio slot that owns it. The wire contract is in [wire.md](wire.md); this guide turns it into client code.

None of this is required. A client that ignores it works: every call that lands on the wrong slot is hopped to its owner. Steering saves that hop.

## The model

1. **Learn.** A response whose call didn't land on its owner slot carries `compio-owner-slot: K` in its headers (in the trailers for a Trailers-Only response). Read it, parse it as a decimal, and store `key → K`, where `key` is the route key the call sent. Bound the cache (an LRU). Ignore a value that doesn't parse, and never fail a call over it.
2. **Pick.** Before a call, look up its key. Unknown key: send the call on the ordinary connection.
3. **Steer.** Known key, slot `K`: send the call on a connection steered to `K`. Open it lazily: dial the server's usual address and port, send `CONNECT slot-K:<port>` before TLS and HTTP/2, read the `200` reply, then run TLS and HTTP/2 on the same socket as usual.
4. **Check.** The reply's `X-Slot-Id` names the slot that actually serves the connection. If it isn't `K` (the server has fewer slots than you thought), stop steering to `K`. Java and Node don't show you the reply; there, a response on the slot-`K` connection that still carries `compio-owner-slot: K` means the same thing: a call that runs on the slot its connection was steered to gets no hint.
5. **Pool.** Keep one connection (or a few) per slot, opened lazily; send a call on the ordinary connection while its slot's connection is opening. Close a slot's connection after 30 s without calls, and reopen it on the next call. A slot whose connection fails (anything but `200`, a timeout) is marked down for a while; its calls go on the ordinary connection meanwhile.

Steer only to a server that sent you a hint. A server without slot routing doesn't parse `CONNECT`; it reads the bytes as HTTP/2 and drops the connection.

The client's choice is never trusted: the server recomputes each call's owner and hops it if needed. A stale cache costs one hop, and that hop's hint corrects it.

## What the server accepts

On a server with `route_by`, the first bytes of every TCP connection decide:

- **`CONNECT slot-K:<port> HTTP/1.1`** (or `HTTP/1.0`), K in range: `HTTP/1.1 200 OK` with `X-Slot-Id: K`, and the connection is served on slot K.
- **K out of range:** still `200`, served on the accepting slot, which `X-Slot-Id` names. Calls work through the hop, and their responses carry hints.
- **A `200` connection may still be closed** before HTTP/2 starts (slot K at its connection limit, or shutting down). Treat it like a failed dial.
- **Any other CONNECT:** another target (`CONNECT example.com:443`, `slot-012`, `Slot-1`), another HTTP version, `Content-Length` or `Transfer-Encoding`, folded header lines, or a bare CR or LF. The reply is `HTTP/1.1 400 Bad Request` and the server closes the connection. The server is never an open proxy.
- **Limits:** the request head, with its final `\r\n\r\n`, must be at most 1 KiB, or the reply is `400`. It must arrive within 5 s, or the server closes the connection without a reply. A connection that sends nothing for 5 s is closed too.
- **Anything else** (an HTTP/2 preface, a TLS ClientHello): served unchanged, as an ordinary connection.

TLS comes after CONNECT, never around it: the CONNECT exchange is plaintext, then the TLS handshake runs on the same socket. The server name for SNI and certificate checks, and `:authority`, stay the server's real name, never `slot-K`. You may send the ClientHello right after the CONNECT head without waiting for the reply; the server keeps those bytes.

Read the reply up to its `\r\n\r\n` and not one byte further. On a plaintext connection the server's HTTP/2 SETTINGS can follow the reply in the same packet, and a reader that buffers past the head loses them.

This guide covers HTTP/2, which the libraries below use. On HTTP/3 the slot travels in the QUIC connection ID instead of a CONNECT; see [wire.md](wire.md#http3-connection-ids-that-name-the-slot).

## Go (grpc-go)

grpc-go takes a custom dialer, `grpc.WithContextDialer`, which can do the CONNECT itself. The dialer below writes the request, reads the reply one byte at a time up to `\r\n\r\n`, checks `200` and `X-Slot-Id`, and returns the socket. grpc-go then runs TLS (if configured) and HTTP/2 on it, with the server name taken from the client's target, as usual.

```go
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
```

A pool keeps the ordinary `ClientConn` and one `ClientConn` per slot, each created with `grpc.NewClient` (which does no I/O until the first call). `grpc.WithIdleTimeout(30*time.Second)` drops a slot's TCP connection after 30 s without calls; the `ClientConn` reconnects on the next one. A failed dial marks the slot down, and its calls go on the ordinary connection.

```go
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
```

The interceptor reads the hint with `grpc.Header` (and `grpc.Trailer`, for a Trailers-Only response). On a steered connection, a hint naming that connection's own slot means the steering didn't take:

```go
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
```

`keyOf` returns the key the call sends, for example from its outgoing metadata:

```go
func shardID(ctx context.Context, _ string) (uint64, bool) {
	md, _ := metadata.FromOutgoingContext(ctx)
	v := md.Get("shard-id")
	if len(v) != 1 {
		return 0, false
	}
	key, err := strconv.ParseUint(v[0], 10, 64)
	return key, err == nil
}

// pool, _ := NewPool("10.0.0.1:50051", shardID, grpc.WithTransportCredentials(creds))
// ctx = metadata.AppendToOutgoingContext(ctx, "shard-id", "7")
// reply, err := kv.NewStoreClient(pool.For(7)).Get(ctx, &kv.GetRequest{Shard: 7})
```

The code above (imports: `bytes`, `context`, `errors`, `fmt`, `net`, `strconv`, `strings`, `sync`, `time`, `google.golang.org/grpc`, `google.golang.org/grpc/metadata`) builds with grpc-go 1.86 and Go 1.26. The steering interop (`scripts/interop/steer.sh`) runs it, with the pool and interceptor below, against a grpc-compio server over plaintext and TLS. The dialer is also tested against a fake CONNECT server: it returns the socket with the bytes after the reply unread, reports a different `X-Slot-Id` as `ErrWrongSlot`, and fails on `400`. For streaming calls, add a `grpc.StreamClientInterceptor` that reads `ClientStream.Header()` the same way.

A custom dialer disables grpc-go's own proxy support (`HTTPS_PROXY`): the steered connection always dials the server directly. See [Through a real HTTP proxy](#through-a-real-http-proxy).

## Java (grpc-java)

grpc-java sends HTTP CONNECT itself when its `ProxyDetector` returns an `HttpConnectProxiedSocketAddress`. To steer, name the server itself as the "proxy" and `slot-K` as the target. You never see the reply, so the `X-Slot-Id` check becomes the hint check described in [The model](#the-model).

```java
import io.grpc.*;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

static ProxyDetector steerTo(int k) {
  return target -> {
    InetSocketAddress server = (InetSocketAddress) target;
    // The target usually arrives unresolved, and the proxy address must be resolved.
    InetSocketAddress proxy = server.isUnresolved()
        ? new InetSocketAddress(InetAddress.getByName(server.getHostString()), server.getPort())
        : server;
    return HttpConnectProxiedSocketAddress.newBuilder()
        .setProxyAddress(proxy)
        .setTargetAddress(InetSocketAddress.createUnresolved("slot-" + k, server.getPort()))
        .build();
  };
}

// One channel per slot, created on first use.
ManagedChannel channelFor(int k) {
  return slots.computeIfAbsent(k, slot -> ManagedChannelBuilder.forTarget("db.example.com:50051")
      .proxyDetector(steerTo(slot))
      .idleTimeout(30, TimeUnit.SECONDS)
      .intercept(new LearnOwner(slot))
      .build());
}
```

- `slots` is a `ConcurrentHashMap<Integer, ManagedChannel>`. The ordinary channel is built the same way without `proxyDetector`, with `new LearnOwner(-1)`.
- The detector resolves the name itself and uses the first address. If the name has several addresses (several servers), steer to an IP address, since a slot number means something only on the server that sent the hint.
- The TLS server name and `:authority` come from the channel's target, not the CONNECT target (grpc-java 1.86.0, tested by the steering interop over plaintext and TLS). `overrideAuthority(String)` sets them explicitly if you need another name.
- A custom detector replaces grpc-java's default one, which reads the system proxy settings.

The interceptor reads the hint from the headers, or from the trailers of a Trailers-Only response:

```java
final class LearnOwner implements ClientInterceptor {
  static final Metadata.Key<String> OWNER =
      Metadata.Key.of("compio-owner-slot", Metadata.ASCII_STRING_MARSHALLER);
  private final int steeredTo; // -1 on the ordinary channel

  LearnOwner(int steeredTo) { this.steeredTo = steeredTo; }

  @Override
  public <Q, R> ClientCall<Q, R> interceptCall(MethodDescriptor<Q, R> method, CallOptions options, Channel next) {
    return new ForwardingClientCall.SimpleForwardingClientCall<Q, R>(next.newCall(method, options)) {
      @Override
      public void start(Listener<R> listener, Metadata headers) {
        Long key = keyOf(method, headers); // the key this call sends, or null
        super.start(new ForwardingClientCallListener.SimpleForwardingClientCallListener<R>(listener) {
          @Override public void onHeaders(Metadata h) { learn(key, h.get(OWNER)); super.onHeaders(h); }
          @Override public void onClose(Status s, Metadata t) { learn(key, t.get(OWNER)); super.onClose(s, t); }
        }, headers);
      }
    };
  }

  private void learn(Long key, String value) {
    if (key == null || value == null) return;
    int owner;
    try { owner = Integer.parseUnsignedInt(value); } catch (NumberFormatException e) { return; }
    if (owner == steeredTo) markDown(steeredTo);  // steering didn't take
    owners.put(key, owner);                        // your bounded key → slot cache
  }
}
```

API names checked against the grpc-java javadoc: `ProxyDetector.proxyFor`, `HttpConnectProxiedSocketAddress.newBuilder().setProxyAddress/.setTargetAddress`, `ManagedChannelBuilder.proxyDetector/.idleTimeout/.overrideAuthority/.intercept`, the `Forwarding*` classes and `Metadata.Key.of`. `HttpConnectProxiedSocketAddress` and `proxyDetector` are marked experimental.

## Node (@grpc/grpc-js)

grpc-js has HTTP CONNECT support for proxies. Its channel options `grpc.http_connect_target` (the CONNECT target) and `grpc.http_connect_creds` (a `Proxy-Authorization` value) are what its own `http_proxy` handling sets. Setting the target directly on a channel steers it: the channel dials its own target, the server, and sends `CONNECT slot-K:<port>` there. These two options are not in grpc-js's documented option list. The server ignores headers, so `grpc.http_connect_creds` isn't needed.

What grpc-js 1.14.7 does with them (tested by the steering interop, `scripts/interop/steer.sh`):

- **The target is a URI.** Write `dns:///slot-K:<port>`. A bare `slot-K:<port>` reads as the scheme `slot-K`, so grpc-js sends `CONNECT <port>:443` (the server answers `400`) on plaintext, and throws `Invalid target` on TLS.
- **TLS checks the CONNECT target's name** (`slot-K`) unless `grpc.ssl_target_name_override` names the server.
- **`:authority` stays the channel's target** (`host:port`) without any option.

```js
const grpc = require('@grpc/grpc-js');

function steeredClient(Client, host, port, k, credentials) {
  return new Client(`${host}:${port}`, credentials, {
    'grpc.http_connect_target': `dns:///slot-${k}:${port}`, // undocumented: a URI
    'grpc.enable_http_proxy': 0,                     // ignore http_proxy / grpc_proxy
    'grpc.ssl_target_name_override': host,           // TLS checks the real name, not slot-K
    'grpc.client_idle_timeout_ms': 30000,
  });
}
```

Read the hint from the call's events:

```js
const call = client.get(request, metadata, (err, reply) => { /* ... */ });
call.on('metadata', (md) => learn(key, md.get('compio-owner-slot')[0]));
call.on('status', (status) => learn(key, status.metadata.get('compio-owner-slot')[0]));
```

`learn` parses a decimal, ignores anything else (including `undefined`), and, on a steered client, marks its slot down when the hint names that slot. As in Java, you never see `X-Slot-Id`.

If `grpc.http_connect_target` doesn't behave this way in your grpc-js version (check against the steering interop), grpc-js has no documented hook for a custom socket (no `createConnection`). Your fallback is the ordinary connection, where calls work through the hop.

## Through a real HTTP proxy

Steering needs a direct TCP path to one server: no proxy, or only a layer-4 pass-through.

- **Never send `CONNECT slot-K` to a real proxy.** It would look up a host named `slot-K` and fail, or reach some other machine with that name.
- **Steering replaces the library's proxy handling.** Go's custom dialer ignores `HTTPS_PROXY`, Java's custom detector replaces the system proxy settings, and in Node `grpc.http_connect_target` takes the place a proxy would use. If your network only lets traffic out through a proxy, don't steer; use the ordinary connection, which can still go through the proxy.
- **Two CONNECTs work in Go only.** Dial the proxy, send `CONNECT server:port` and read its reply, then run the `CONNECT slot-K` handshake inside the tunnel. Java and Node send only one CONNECT, so they can't steer through a proxy.
- **Layer-4 load balancers** pass CONNECT through, but a slot number means something only on the server that sent the hint. Behind a balancer with several servers, the steered connection may reach another server. That still works, but through the hop, so steer to a server's own address.
- **Layer-7 proxies** (anything that terminates HTTP/2) don't pass CONNECT through to the server. Hints still reach the client, but there is no way to act on them.
