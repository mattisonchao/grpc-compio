// The grpc-java side of the steering interop (scripts/interop/steer.sh): a
// stock grpc-java client that steers calls to the core that owns them, with
// the ProxyDetector and interceptor of skills/core-routing/generic-clients.md,
// against grpc-compio's interop-steer-server.
//
//   java -cp 'deps/*' Steer.java --server_host=localhost --server_port=10000 --cores=4
//       [--use_tls --ca_file=ca.pem --server_host_override=foo.test.google.fr]
//
// For each key 0..2*cores-1: a call on the ordinary channel runs on the
// key's owner and carries compio-owner-core naming it; the interceptor
// learns it; the same call on a channel steered to the owner (CONNECT
// core-K, sent by grpc-java itself) runs there with no hint, and its
// :authority is the channel's target (or the override), never core-K. A
// channel steered past the server's cores still works, through the hop, and
// its calls carry the hint (Java never sees X-Core-Id).
//
// Prints OK and exits 0, or FAIL lines and exits 1.

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ClientInterceptor;
import io.grpc.ClientInterceptors;
import io.grpc.ForwardingClientCall;
import io.grpc.ForwardingClientCallListener;
import io.grpc.Grpc;
import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import io.grpc.ProxyDetector;
import io.grpc.Status;
import io.grpc.TlsChannelCredentials;
import io.grpc.ChannelCredentials;
import io.grpc.stub.ClientCalls;
import io.grpc.stub.MetadataUtils;
import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public final class Steer {
  // ---- From generic-clients.md. ----

  static ProxyDetector steerTo(int k) {
    return target -> {
      InetSocketAddress server = (InetSocketAddress) target;
      // The target usually arrives unresolved, and the proxy address must be resolved.
      InetSocketAddress proxy = server.isUnresolved()
          ? new InetSocketAddress(InetAddress.getByName(server.getHostString()), server.getPort())
          : server;
      return HttpConnectProxiedSocketAddress.newBuilder()
          .setProxyAddress(proxy)
          .setTargetAddress(InetSocketAddress.createUnresolved("core-" + k, server.getPort()))
          .build();
    };
  }

  static final Metadata.Key<String> OWNER =
      Metadata.Key.of("compio-owner-core", Metadata.ASCII_STRING_MARSHALLER);
  static final Metadata.Key<String> ROUTE_KEY =
      Metadata.Key.of("x-route-key", Metadata.ASCII_STRING_MARSHALLER);

  static final Map<Long, Integer> owners = new ConcurrentHashMap<>();
  static final Map<Integer, Boolean> down = new ConcurrentHashMap<>();

  static void markDown(int k) {
    down.put(k, true);
  }

  static Long keyOf(MethodDescriptor<?, ?> method, Metadata headers) {
    String v = headers.get(ROUTE_KEY);
    if (v == null) return null;
    try { return Long.parseUnsignedLong(v); } catch (NumberFormatException e) { return null; }
  }

  static final class LearnOwner implements ClientInterceptor {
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
      owners.put(key, owner);                        // your bounded key → core cache
    }
  }

  // ---- The test. ----

  /** grpc.testing.TestService/EmptyCall with raw bytes: Empty is zero bytes. */
  static final MethodDescriptor.Marshaller<byte[]> BYTES = new MethodDescriptor.Marshaller<>() {
    @Override public InputStream stream(byte[] value) { return new ByteArrayInputStream(value); }
    @Override public byte[] parse(InputStream stream) {
      try { return stream.readAllBytes(); } catch (java.io.IOException e) { throw new RuntimeException(e); }
    }
  };
  static final MethodDescriptor<byte[], byte[]> EMPTY_CALL = MethodDescriptor.<byte[], byte[]>newBuilder()
      .setType(MethodDescriptor.MethodType.UNARY)
      .setFullMethodName("grpc.testing.TestService/EmptyCall")
      .setRequestMarshaller(BYTES)
      .setResponseMarshaller(BYTES)
      .build();

  record Result(String served, String authority, String hint) {}

  static Result call(Channel channel, long key) {
    Metadata headers = new Metadata();
    headers.put(ROUTE_KEY, Long.toString(key));
    AtomicReference<Metadata> got = new AtomicReference<>();
    AtomicReference<Metadata> trailers = new AtomicReference<>();
    Channel ch = ClientInterceptors.intercept(channel,
        MetadataUtils.newCaptureMetadataInterceptor(got, trailers),
        MetadataUtils.newAttachHeadersInterceptor(headers));
    ClientCalls.blockingUnaryCall(ch, EMPTY_CALL, CallOptions.DEFAULT.withDeadlineAfter(10, TimeUnit.SECONDS), new byte[0]);
    Metadata h = got.get();
    Metadata t = trailers.get();
    String hint = h.get(OWNER) != null ? h.get(OWNER) : (t == null ? null : t.get(OWNER));
    return new Result(h.get(Metadata.Key.of("x-served-core", Metadata.ASCII_STRING_MARSHALLER)),
        h.get(Metadata.Key.of("x-authority", Metadata.ASCII_STRING_MARSHALLER)), hint);
  }

  public static void main(String[] args) throws Exception {
    Map<String, String> flags = new HashMap<>();
    for (String a : args) {
      String[] kv = a.replaceFirst("^--", "").split("=", 2);
      flags.put(kv[0], kv.length == 2 ? kv[1] : "true");
    }
    String host = flags.getOrDefault("server_host", "localhost");
    int port = Integer.parseInt(flags.getOrDefault("server_port", "10000"));
    int cores = Integer.parseInt(flags.getOrDefault("cores", "4"));
    boolean tls = Boolean.parseBoolean(flags.getOrDefault("use_tls", "false"));
    String override = flags.get("server_host_override");
    String target = host + ":" + port;

    ChannelCredentials creds = tls
        ? TlsChannelCredentials.newBuilder().trustManager(new File(flags.get("ca_file"))).build()
        : InsecureChannelCredentials.create();
    // The expected :authority: the channel's target, or the override.
    String authority = override != null ? override : target;

    List<String> fails = new ArrayList<>();
    List<ManagedChannel> channels = new ArrayList<>();
    java.util.function.IntFunction<ManagedChannel> build = k -> {
      ManagedChannelBuilder<?> b = Grpc.newChannelBuilder(target, creds)
          .idleTimeout(30, TimeUnit.SECONDS)
          .intercept(new LearnOwner(k));
      if (k >= 0) b.proxyDetector(steerTo(k));
      if (override != null) b.overrideAuthority(override);
      ManagedChannel c = b.build();
      channels.add(c);
      return c;
    };
    ManagedChannel plain = build.apply(-1);
    Map<Integer, ManagedChannel> steered = new HashMap<>();

    for (long key = 0; key < 2L * cores; key++) {
      String owner = Long.toString(key % cores);
      try {
        Result r = call(plain, key);
        if (!owner.equals(r.served())) fails.add("key " + key + ": ordinary call ran on core " + r.served() + ", want " + owner);
        if (!owner.equals(r.hint())) fails.add("key " + key + ": ordinary call's hint " + r.hint() + ", want " + owner);
        Integer learned = owners.get(key);
        if (learned == null || !owner.equals(learned.toString())) {
          fails.add("key " + key + ": learned " + learned + ", want " + owner);
          continue;
        }
        ManagedChannel cc = steered.computeIfAbsent(learned, build::apply);
        r = call(cc, key);
        if (!owner.equals(r.served())) fails.add("key " + key + ": steered call ran on core " + r.served() + ", want " + owner);
        if (r.hint() != null) fails.add("key " + key + ": steered call carried hint " + r.hint());
        if (!authority.equals(r.authority())) fails.add("key " + key + ": steered call's :authority " + r.authority() + ", want " + authority);
        if (down.containsKey(learned)) fails.add("key " + key + ": core " + learned + " marked down");
      } catch (RuntimeException e) {
        fails.add("key " + key + ": " + e);
      }
    }

    // Past the server's cores: still served (through the hop), with a hint.
    int past = cores + 5;
    try {
      Result r = call(build.apply(past), 0);
      if (!"0".equals(r.served())) fails.add("core " + past + ": call ran on core " + r.served() + ", want 0");
      if (!"0".equals(r.hint())) fails.add("core " + past + ": hint " + r.hint() + ", want 0");
    } catch (RuntimeException e) {
      fails.add("core " + past + ": " + e);
    }

    for (ManagedChannel c : channels) c.shutdownNow();
    for (String f : fails) System.out.println("FAIL " + f);
    if (!fails.isEmpty()) System.exit(1);
    System.out.printf("OK grpc-java steered %d keys over %d cores (tls=%s)%n", 2 * cores, cores, tls);
  }
}
