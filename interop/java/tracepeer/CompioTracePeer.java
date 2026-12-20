/*
 * Trace propagation interop (gRFC A72), against grpc-java.
 *
 * interop/java/tracepeer/Dockerfile copies this file into the pinned grpc-java
 * checkout's interop-testing module and builds it there, so it uses that
 * version's OpenTelemetry module (grpc-opentelemetry).
 *
 *   CompioTracePeer server --port=P [--next=HOST:PORT] --propagator=w3c|bin --spans=FILE
 *   CompioTracePeer client --server=HOST:PORT --propagator=w3c|bin --spans=FILE
 *
 * The same peer as interop/go/tracepeer: as a server it answers
 * grpc.testing.TestService/UnaryCall itself, or relays it to --next from
 * its handler; as a client it makes one UnaryCall inside a root span named
 * "interop.root". It traces with grpc-java's OpenTelemetry module, carrying
 * context in W3C traceparent (w3c) or grpc-trace-bin (bin), and appends each
 * finished span to --spans as a JSON line.
 */
package io.grpc.testing.integration;

import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.netty.InternalNettyChannelBuilder;
import io.grpc.netty.InternalNettyServerBuilder;
import io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.NettyServerBuilder;
import io.grpc.opentelemetry.GrpcOpenTelemetry;
import io.grpc.opentelemetry.GrpcTraceBinContextPropagator;
import io.grpc.opentelemetry.InternalGrpcOpenTelemetry;
import io.grpc.stub.StreamObserver;
import io.grpc.testing.integration.Messages.SimpleRequest;
import io.grpc.testing.integration.Messages.SimpleResponse;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Scope;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.context.propagation.TextMapPropagator;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.sdk.trace.export.SpanExporter;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

public final class CompioTracePeer {
  /**
   * A plaintext channel to `target` traced by `otel` only. grpc-census is on
   * interop-testing's classpath, and its tracing (on by default) would write
   * its own, unsampled grpc-trace-bin over OpenTelemetry's.
   */
  private static ManagedChannel channel(String target, GrpcOpenTelemetry otel) {
    NettyChannelBuilder builder = NettyChannelBuilder.forTarget(target).usePlaintext();
    InternalNettyChannelBuilder.setTracingEnabled(builder, false);
    InternalNettyChannelBuilder.setStatsEnabled(builder, false);
    otel.configureChannelBuilder(builder);
    return builder.build();
  }

  /** Appends each span to a file as a JSON line. */
  private static final class FileExporter implements SpanExporter {
    private final OutputStream out;

    FileExporter(String path) throws IOException {
      out = new FileOutputStream(path, true);
    }

    private static String quote(String s) {
      return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    @Override
    public synchronized CompletableResultCode export(Collection<SpanData> spans) {
      try {
        for (SpanData span : spans) {
          String parent = span.getParentSpanContext().isValid()
              ? span.getParentSpanContext().getSpanId() : "";
          String line = "{\"name\":" + quote(span.getName())
              + ",\"kind\":" + quote(span.getKind().name().toLowerCase(Locale.ROOT))
              + ",\"trace_id\":" + quote(span.getTraceId())
              + ",\"span_id\":" + quote(span.getSpanId())
              + ",\"parent_span_id\":" + quote(parent)
              + ",\"process\":\"grpc-java\"}\n";
          out.write(line.getBytes(StandardCharsets.UTF_8));
        }
        out.flush();
        return CompletableResultCode.ofSuccess();
      } catch (IOException e) {
        return CompletableResultCode.ofFailure();
      }
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      return CompletableResultCode.ofSuccess();
    }
  }

  private static final class Relay extends TestServiceGrpc.TestServiceImplBase {
    private final TestServiceGrpc.TestServiceBlockingStub next;

    Relay(TestServiceGrpc.TestServiceBlockingStub next) {
      this.next = next;
    }

    @Override
    public void unaryCall(SimpleRequest request, StreamObserver<SimpleResponse> response) {
      try {
        response.onNext(next != null ? next.unaryCall(request) : SimpleResponse.getDefaultInstance());
        response.onCompleted();
      } catch (RuntimeException e) {
        response.onError(e);
      }
    }
  }

  public static void main(String[] args) throws Exception {
    if (args.length < 1) {
      throw new IllegalArgumentException("usage: CompioTracePeer server|client [flags]");
    }
    Map<String, String> flags = new HashMap<>();
    for (int i = 1; i < args.length; i++) {
      String arg = args[i];
      if (!arg.startsWith("--")) {
        throw new IllegalArgumentException("unexpected argument " + arg);
      }
      int eq = arg.indexOf('=');
      flags.put(eq < 0 ? arg.substring(2) : arg.substring(2, eq), eq < 0 ? "true" : arg.substring(eq + 1));
    }
    String spans = flags.get("spans");
    if (spans == null) {
      throw new IllegalArgumentException("--spans is required");
    }
    SdkTracerProvider provider = SdkTracerProvider.builder()
        .addSpanProcessor(SimpleSpanProcessor.create(new FileExporter(spans)))
        .build();
    String propagatorName = flags.getOrDefault("propagator", "w3c");
    TextMapPropagator propagator;
    switch (propagatorName) {
      case "w3c":
        propagator = W3CTraceContextPropagator.getInstance();
        break;
      case "bin":
        propagator = GrpcTraceBinContextPropagator.defaultInstance();
        break;
      default:
        throw new IllegalArgumentException("unknown --propagator " + propagatorName);
    }
    OpenTelemetrySdk sdk = OpenTelemetrySdk.builder()
        .setTracerProvider(provider)
        .setPropagators(ContextPropagators.create(propagator))
        .build();
    GrpcOpenTelemetry.Builder builder = GrpcOpenTelemetry.newBuilder().sdk(sdk).disableAllMetrics();
    InternalGrpcOpenTelemetry.enableTracing(builder, true);
    GrpcOpenTelemetry otel = builder.build();

    switch (args[0]) {
      case "server": {
        TestServiceGrpc.TestServiceBlockingStub next = null;
        if (flags.containsKey("next")) {
          next = TestServiceGrpc.newBlockingStub(channel(flags.get("next"), otel));
        }
        NettyServerBuilder server = NettyServerBuilder.forPort(Integer.parseInt(flags.get("port")));
        // As for channels: census would read grpc-trace-bin as well.
        InternalNettyServerBuilder.setTracingEnabled(server, false);
        InternalNettyServerBuilder.setStatsEnabled(server, false);
        otel.configureServerBuilder(server);
        Server running = server.addService(new Relay(next)).build().start();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
          running.shutdownNow();
          provider.shutdown();
        }));
        running.awaitTermination();
        break;
      }
      case "client": {
        ManagedChannel channel = channel(flags.get("server"), otel);
        Span root = sdk.getTracer("interop").spanBuilder("interop.root").startSpan();
        try (Scope scope = root.makeCurrent()) {
          TestServiceGrpc.newBlockingStub(channel).unaryCall(SimpleRequest.getDefaultInstance());
        } finally {
          root.end();
          channel.shutdownNow();
          provider.shutdown().join(5, java.util.concurrent.TimeUnit.SECONDS);
        }
        break;
      }
      default:
        throw new IllegalArgumentException("unknown mode " + args[0]);
    }
  }
}
