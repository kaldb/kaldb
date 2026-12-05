package com.slack.astra.benchmark;

import com.google.protobuf.ByteString;
import com.google.protobuf.util.JsonFormat;
import com.slack.astra.otlp.OtlpTraceRequestParser;
import com.slack.astra.preprocessor.PreprocessorRateLimiter;
import com.slack.astra.proto.schema.Schema;
import com.slack.service.murron.trace.Trace;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.InstrumentationScope;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.resource.v1.Resource;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import io.opentelemetry.proto.trace.v1.ScopeSpans;
import io.opentelemetry.proto.trace.v1.Span;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

/** Measures OTLP parsing/conversion and subsequent span serialization without network I/O. */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(
    value = 2,
    jvmArgsAppend = {"--enable-preview", "-Xms512m", "-Xmx512m"})
public class OtlpIngestBenchmark {
  /** Number of spans per request. Scores and allocation are per request, not per span. */
  @Param({"1", "64", "512"})
  public int batchSize;

  /** Wire format; JSON uses OTLP hexadecimal IDs. */
  @Param({"protobuf", "json"})
  public String format;

  /** Empty dynamic schema or a string default with a keyword subfield. */
  @Param({"empty", "mapped"})
  public String schemaKind;

  private byte[] protobuf;
  private String json;
  private Schema.IngestSchema schema;

  private static KeyValue attr(String key, String value) {
    return KeyValue.newBuilder()
        .setKey(key)
        .setValue(AnyValue.newBuilder().setStringValue(value))
        .build();
  }

  /** Builds equivalent protobuf/JSON inputs and checks conversion outside measured execution. */
  @Setup
  public void setup() throws Exception {
    schema =
        schemaKind.equals("mapped")
            ? Schema.IngestSchema.newBuilder()
                .putDefaults(
                    "strings",
                    Schema.DefaultField.newBuilder()
                        .setMatchMappingType("string")
                        .setMapping(
                            Schema.SchemaField.newBuilder()
                                .setType(Schema.SchemaFieldType.TEXT)
                                .putFields(
                                    "keyword",
                                    Schema.SchemaField.newBuilder()
                                        .setType(Schema.SchemaFieldType.KEYWORD)
                                        .setIgnoreAbove(256)
                                        .build()))
                        .build())
                .build()
            : Schema.IngestSchema.getDefaultInstance();
    ScopeSpans.Builder scope =
        ScopeSpans.newBuilder()
            .setScope(
                InstrumentationScope.newBuilder()
                    .setName("io.opentelemetry.http")
                    .setVersion("1.30.0"));
    for (int i = 0; i < batchSize; i++) {
      Span.Builder span =
          Span.newBuilder()
              .setTraceId(
                  ByteString.copyFrom(
                      new byte[] {0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15}))
              .setSpanId(ByteString.copyFrom(new byte[] {1, 2, 3, 4, 5, 6, 7, (byte) i}))
              .setParentSpanId(ByteString.copyFrom(new byte[] {8, 9, 10, 11, 12, 13, 14, 15}))
              .setName("GET /api/products/" + i)
              .setKind(Span.SpanKind.SPAN_KIND_SERVER)
              .setStartTimeUnixNano(1700000000123456789L + i * 1000)
              .setEndTimeUnixNano(1700000000555556789L + i * 1000)
              .addAttributes(attr("http.request.method", "GET"))
              .addAttributes(attr("url.path", "/api/products/" + i))
              .addAttributes(attr("server.address", "frontend.default.svc.cluster.local"))
              .addAttributes(attr("network.protocol.version", "1.1"))
              .addAttributes(attr("user_agent.original", "Mozilla/5.0 benchmark"))
              .addAttributes(
                  KeyValue.newBuilder()
                      .setKey("http.response.status_code")
                      .setValue(AnyValue.newBuilder().setIntValue(200)))
              .addAttributes(
                  KeyValue.newBuilder()
                      .setKey("retry")
                      .setValue(AnyValue.newBuilder().setBoolValue(false)))
              .addAttributes(
                  KeyValue.newBuilder()
                      .setKey("measurement")
                      .setValue(AnyValue.newBuilder().setDoubleValue(12.5)));
      scope.addSpans(span);
    }
    ExportTraceServiceRequest request =
        ExportTraceServiceRequest.newBuilder()
            .addResourceSpans(
                ResourceSpans.newBuilder()
                    .setResource(
                        Resource.newBuilder()
                            .addAttributes(attr("service.name", "frontend"))
                            .addAttributes(attr("service.version", "1.2.3"))
                            .addAttributes(attr("deployment.environment", "benchmark"))
                            .addAttributes(attr("host.name", "benchmark-host")))
                    .addScopeSpans(scope))
            .build();
    protobuf = request.toByteArray();
    json = JsonFormat.printer().omittingInsignificantWhitespace().print(request);
    // Exercise standard OTLP JSON hexadecimal IDs, rather than generic protobuf base64 IDs.
    var tree = new com.fasterxml.jackson.databind.ObjectMapper().readTree(json);
    for (var resource : tree.get("resourceSpans")) {
      for (var group : resource.get("scopeSpans")) {
        for (var item : group.get("spans")) {
          for (String name : List.of("traceId", "spanId", "parentSpanId")) {
            ((com.fasterxml.jackson.databind.node.ObjectNode) item)
                .put(
                    name,
                    java.util.HexFormat.of()
                        .formatHex(java.util.Base64.getDecoder().decode(item.get(name).asText())));
          }
        }
      }
    }
    json = tree.toString();
    var binaryResult = OtlpTraceRequestParser.parseProtobuf(protobuf, "otel_traces", schema);
    var jsonResult = OtlpTraceRequestParser.parseJson(json, "otel_traces", schema);
    if (!binaryResult.equals(jsonResult)) throw new AssertionError("fixture conversion mismatch");
  }

  /** Parses and converts one complete request. */
  @Benchmark
  public Map<String, List<Trace.Span>> parse() throws Exception {
    return format.equals("json")
        ? OtlpTraceRequestParser.parseJson(json, "otel_traces", schema)
        : OtlpTraceRequestParser.parseProtobuf(protobuf, "otel_traces", schema);
  }

  /** Adds the existing rate-limit size walk and per-span Kafka value serialization. */
  @Benchmark
  public void parseAndSerialize(Blackhole blackhole) throws Exception {
    List<Trace.Span> spans = parse().get("otel_traces");
    blackhole.consume(PreprocessorRateLimiter.getSpanBytes(spans));
    for (Trace.Span span : spans) {
      blackhole.consume(span.toByteArray());
    }
  }
}
