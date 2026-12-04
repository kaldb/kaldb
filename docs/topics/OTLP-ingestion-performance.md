# OTLP ingestion performance investigation

This investigation profiles `POST /v1/traces` and the conversion/producer path introduced by
PR #55. The performance branch is based on `mansu/otel_span_ingestion`; its PR targets that
branch so the changes can be reviewed independently.

## Method and limits

The baseline production code is `ac2455fa`. Benchmark tooling is in `d4e65084`; `fd75ef91`
also includes the opt-in HTTP workload. Neither tooling commit changes production behavior.
Run instructions are in [the benchmark README](../../benchmarks/README.md#otlp-ingestion-profiling).

JMH 1.37 uses one worker, two fresh JVM forks, three one-second warmup iterations and five
one-second measurement iterations per fork, JDK 25, and a fixed 512 MiB heap. The comparison
uses 512 spans per request, eight mixed scalar span attributes, four resource attributes,
instrumentation scope metadata, parent IDs and span kind. JSON IDs are hexadecimal. The
empty schema uses default field inference; the mapped schema adds a TEXT string default
with a KEYWORD subfield. Setup checks protobuf/JSON conversion equivalence outside timing.

JMH reports time and `gc.alloc.rate.norm` **per request**; divide allocation by 512 to obtain
bytes per span. `parseAndSerialize` includes the rate-limit size walk and span protobuf
serialization, but excludes Kafka records, networking and broker acknowledgments. Raw
measurements, confidence intervals and environment metadata accompany the final results.

The measurements are local to an Apple Silicon macOS host. The main Astra Docker stack
remained running. These are synthetic experiments, not production throughput estimates;
real span sizes, schema defaults, cardinality, concurrency, gzip, broker performance and
GC behavior can change the limiting stage. JMH time comparisons exclude JFR. Separate JFR
CPU/allocation recordings identify hot stacks; their allocation samples are estimates.
The summary tool discards the first second because the first allocation sample can carry
weight from allocation before recording began. Inclusive stack counts must not be added.

The HTTP experiment uses a fresh embedded Kafka/ZooKeeper fixture and an actual Armeria
HTTP server/client. Ten requests warm it up, followed by 100 one-span requests with seeded
1–75 ms idle gaps. Timing runs leave JFR disabled; separate recordings identify waits. It verifies that all 110 spans
eventually reach Kafka. It is deliberately an idle-load experiment; it does not establish
sustained throughput, high-concurrency fairness, shutdown under saturation or production p99.

Default nontransactional HTTP success follows `KafkaProducer.send()`, without awaiting its
future. Accordingly, HTTP latency measures submission, **not broker-confirmed delivery**.
This investigation preserves that behavior. Transactional mode continues to await commit.

## Profile evidence

In the initial protobuf CPU recording, 360 of 655 workload execution samples include
`OtlpTraceRequestParser.convert`; 155 include `SpanFormatter.convertKVtoProtoDefault`.
`Hex.encodeHex` is the leaf in 45 samples. Allocation samples implicate formatter stream
pipelines, generated schema-map access, tag builders, and span-conversion intermediates.
This supports reducing conversion overhead; it does not quantify the independent benefit
of each small refactor.

The JSON recording shows both Jackson parsing/writing and Gson reading/protobuf reflection.
The implementation constructs a Jackson tree to rewrite IDs, serializes it back to text,
then invokes protobuf's Gson-based JSON parser. The extra representation and parse are real
costs. A replacement parser needs a dedicated compatibility investigation and is deferred.

The initial HTTP wait recording contains 138 producer idle sleeps totaling 7.30 thread-seconds
and 98 waits through `BulkIngestRequest.getResponse` totaling 3.19 thread-seconds. These are
aggregate thread durations, not additive request latency. Observed response median is
41.507 ms and p95 is 61.530 ms. All 110 spans reached Kafka.

## Changes evaluated

Conversion changes avoid ID byte-array → hex String → UTF-8 round trips, encode directly
into hexadecimal bytes using safe protobuf copying, share the immutable dataset tag across
the request, size the output span list once, append span attributes directly, and use
constant span-kind strings. The shared formatter replaces a per-string stream/Optional
search with the same first-match loop and builds dotted field names with concatenation.
Existing schema rules, tag ordering, field values and serialized span representation remain
the contract; nested/schema coverage and high-bit/empty-ID fixtures check them.

Producer changes replace empty-queue draining followed by a 50 ms sleep with a timed queue
poll, then drain the currently available burst. The existing `producerSleepMs` system
property becomes the idle poll timeout, rather than a delay imposed on arriving requests.
The default stays 50 ms; no runtime config field or Kafka setting is added.

Removing the sleep exposes an existing race: `SynchronousQueue.offer()` loses a response
if its caller has not started waiting. A retained one-shot future fixes that race while
keeping `getResponse()` interruptible. The nontransactional exception path also needs to
publish the response it constructs. Errors are isolated per nontransactional request so a
bad request cannot relabel earlier successes or skip later requests in the drained batch.
Negative idle timeouts are rejected to prevent an accidental busy loop. New tests reproduced early-completion loss, idle
wakeup delay, and missing error completion before the fixes and pass afterward.

## Before/after results

The conversion candidate is commit `fc70026d`. The producer candidate is `fd33d44d`.
The following are JMH means in microseconds per **512-span request**, with allocation
normalized to bytes per span. Raw iteration values and JMH confidence intervals are in
[the experiment data](../../benchmarks/results/otel-ingest-2026-12-04.json).

| Stage | Format | Schema | Before µs | After µs | Less time | Before B/span | After B/span | Less allocation |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| parse | protobuf | empty | 732.2 | 645.2 | 11.9% | 10275.1 | 8103.8 | 21.1% |
| parse | protobuf | mapped | 1135.1 | 842.2 | 25.8% | 13785.8 | 9478.4 | 31.2% |
| parse | json | empty | 4451.9 | 4371.9 | 1.8% | 27782.8 | 25611.5 | 7.8% |
| parse | json | mapped | 4816.6 | 4598.5 | 4.5% | 31149.3 | 26974.1 | 13.4% |
| parseAndSerialize | protobuf | empty | 1142.8 | 998.3 | 12.6% | 11011.5 | 8840.3 | 19.7% |
| parseAndSerialize | protobuf | mapped | 1822.8 | 1460.9 | 19.9% | 15112.7 | 10793.3 | 28.6% |
| parseAndSerialize | json | empty | 4850.9 | 4840.1 | 0.2% | 28475.3 | 26348.0 | 7.5% |
| parseAndSerialize | json | mapped | 5590.3 | 5383.0 | 3.7% | 32476.2 | 28301.0 | 12.9% |

Allocation reductions are consistent across forks. Protobuf mean conversion time improves
in both schemas. JSON time differences are small relative to noise/confidence intervals;
this experiment supports lower JSON allocation, not a reliable JSON throughput claim.
Each group of conversion refactors is measured together, not individually.

The uninstrumented idle HTTP comparison alternates original and candidate producers in
fresh JVMs, with the candidate converter held constant. The original producer/request classes
were compiled from `fd75ef91` and placed ahead of current classes on the diagnostic classpath.
This isolates the producer changes without rebuilding or modifying the live Docker stack.
The current test fixture, seeded gaps, client and broker configuration are held constant.

| Run | Before median ms | After median ms | Before p95 ms | After p95 ms | Eventual spans per phase |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 37.472 | 5.117 | 55.569 | 8.902 | 110/110 |
| 2 | 39.529 | 5.281 | 57.902 | 8.533 | 110/110 |

Here p95 is the 95th sorted sample of 100, not a production tail-latency estimate. The
separate candidate JFR profile records only two response waits above 1 ms (2.13 ms in total),
versus 98 (3.19 seconds) originally. The idle producer still parks while no work exists;
that is expected. Request arrivals wake its queue poll instead of waiting for a sleep.

## Verification

The final relevant regression suite ran 72 tests, zero failures/errors, two skipped (the
opt-in profiling workload and an existing disabled transactional test). It covers OTLP
parsing/API behavior, bulk API parsing/ingestion, producer recovery, rate limiting and schema
formatting. Both initial concurrency regressions and the mixed nontransactional batch/negative
poll-timeout regressions were observed failing before their fixes. Every HTTP experiment
checks actual eventual delivery. A deliberate invalid JMH parameter also verified that the
runner exits nonzero rather than silently accepting incomplete results. The entire repository
suite was not run; high-concurrency/broker-failure performance remains a follow-up.

## Optimization opportunities and the evidence each needs

| Area | Opportunity | Evidence or next experiment |
| --- | --- | --- |
| Wire format | Prefer protobuf when the client supports it | Baseline JSON is substantially slower and allocates more in this fixture; verify with the actual SDK/Collector payloads. JSON remains supported. |
| Collector batching | Amortize HTTP/resource/scope overhead; bound batches by practical decoded byte size | Sweep 1/64/512/1024 spans and attribute sizes, report latency and memory as well as spans/s. The harness supports 1/64/512. |
| JSON conversion | Replace the tree → text → second-parser bridge with a tested OTLP-aware streaming conversion | Jackson and Gson both appear in the CPU profile. Test unknown fields/enums, ID handling, integer precision, nesting and malformed input before adopting it. |
| Schema lookup | Resolve immutable schema fields/default mappings once per request or schema revision | Generated empty-map objects and default lookup appear in allocation samples. Measure a scoped compiled-schema design; avoid an unbounded global cache. |
| Attribute conversion | Append directly; avoid temporary collections and numeric stringify/parse round trips | Formatter/attribute conversion is a measured CPU/allocation cost. Preserve numeric coercion, failed fields, ignoreAbove, nested map/list behavior and tag order. |
| Span IDs and metadata | Avoid intermediary strings, repeated kind transformations and dataset tags | Evaluated in this change. Keep on-wire IDs byte-for-byte identical; raw binary IDs would change stored behavior. |
| Body handling | Avoid a request-body copy if the current `HttpData` representation actually copies | Profile byte-array allocations with realistic body sizes before changing ownership/lifetimes. Streaming changes memory residency and error handling. |
| HTTP compression | Compare gzip and identity according to bandwidth and decompression CPU | Measure wire bytes, decoder CPU, latency, peak decoded memory and concurrent load; no universal compression setting wins. |
| Producer wakeup | Wake on work instead of sleeping while requests wait | Confirmed by the HTTP wait recording; evaluated here with retained completion first. |
| Backpressure | Bound pending requests and decoded/in-flight bytes; define overload/retry behavior | The current pending queue is unbounded. Run a slow/full/unavailable broker workload and track queue age, heap, rejected requests and recovery time. This changes admission semantics. |
| HTTP completion | Consider asynchronous completion rather than one blocked request thread per Kafka submission | Profile executor queueing, parked threads and memory at 1/8/32/128 concurrent clients. Separate parse CPU from producer wait; simply moving blocking work onto an event loop is unsafe. |
| Producer CPU parallelism | Parallelize serialization or route to independent workers only if the single worker saturates | Measure producer CPU, queue age, Kafka send blocking and per-partition traffic. Preserve transaction ownership, batching, ordering and fairness. |
| Dataset/partition routing | Cache immutable resolved partition lists on metadata changes; avoid repeated scans/parseInt | Current code scans throughput-sorted datasets and reconstructs partition lists. Sweep dataset/partition counts, retain wildcard precedence, and test invalidation/thread publication. |
| Rate limiting | Avoid duplicate routing/size work; investigate limiter contention | Profile size-walk CPU and monitor contention with concurrent traffic. Protobuf sizes are memoized, so size checking is not necessarily repeated serialization. Preserve per-span floors and burst semantics. |
| Kafka batching/compression | Sweep batch.size, linger.ms and compression.type | Measure broker-confirmed throughput/latency, queue time, compression ratio, CPU and per-partition skew. Keep acknowledgment/idempotence settings fixed. |
| Durability/transactions | Measure commit overhead and delivery acknowledgment explicitly | HTTP success in the default path is not a durability measurement. Define the required contract before changing completion to broker acknowledgments or changing transaction boundaries. |
| JVM and allocation | Tune heap/GC only after reducing unnecessary work | Use GC pauses, allocation rate, live set, promotion and process CPU under sustained load; compare collectors under an explicit latency/throughput target. |
| Diagnostics | Split decode/convert/queue/send/ack timings with low-cardinality labels; avoid excessive failure-path logging | Quantify instrumentation cost. Rate-limit malformed/error workloads before adding broad stack logging or per-span metrics. |
| Downstream capacity | Check Kafka/network/indexer capacity before adding preprocessors | Measure broker I/O, partition lag, indexer CPU and end-to-end visibility. Faster submission can move the bottleneck downstream. |

Kafka tuning must be based on the actual client version, **3.5.0** here. In particular,
Kafka 3.5 defaults `linger.ms` to 0; later-version defaults should not be assumed. Compression
operates on Kafka batches, so batching changes its efficiency. See the
[Kafka 3.5 producer reference](https://kafka.apache.org/35/generated/producer_config.html).
For interpreting CPU versus stall events and instrumentation overhead, see the
[JDK 25 JFR guide](https://docs.oracle.com/en/java/javase/25/troubleshoot/troubleshoot-performance-issues-using-jfr.html).
