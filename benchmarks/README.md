Astra benchmarks
---------------

### OTLP ingestion profiling

Use JDK 25 and Python 3.11 or newer; build just the benchmark dependency graph:

```bash
mvn -pl benchmarks -am package -DskipTests
python3 benchmarks/otel_ingest.py --label baseline -- -p batchSize=512 -p schemaKind=empty
python3 benchmarks/otel_ingest.py --label baseline-profile --profile -- -p batchSize=512 -p schemaKind=empty -p format=protobuf -f 1
```

`OtlpIngestBenchmark` measures parsing/conversion and parsing plus rate-limit sizing and
Kafka-value serialization. It supports 1/64/512-span batches, protobuf/hex-ID JSON, and empty or
mapped schemas. Each score and `gc.alloc.rate.norm` is **per request**; divide by `batchSize`
for per-span costs. Fixture generation and protobuf/JSON equivalence checks run outside timing.
The defaults use two fresh JVM forks, three warmup iterations, five measurement iterations,
and a fixed 512 MiB heap. Pass normal JMH options after `--` to change the workload.

Outputs include raw JMH JSON, console output, revision, dirty status, JVM, platform and exact
command under ignored `benchmarks/jmh-output/otel-ingest/<label>/`. Use unique labels. Run
JFR separately from timing comparisons; summarize a recording with:

```bash
python3 benchmarks/otel_ingest.py --summarize-jfr path/to/profile.jfr
```

These synthetic single-thread measurements exclude HTTP/gzip, executor queueing, Kafka broker
acknowledgments, and indexing. They are not service capacity or end-to-end latency measurements.
Use the same machine, JVM, workload, and container state for before/after runs.
See [the investigation and optimization survey](../docs/topics/OTLP-ingestion-performance.md)
for the measured results and the remaining experiments.

An opt-in integration workload exercises the real HTTP endpoint with embedded Kafka and
ZooKeeper. It sends ten warmup requests and 100 measured one-span requests with seeded
idle gaps, writes individual latencies, and verifies all 110 spans
eventually reach Kafka. It requires local socket access and is skipped during normal tests:

```bash
mvn -pl astra '-Dtest=OtlpTraceIngestApiTest#profilesIdleHttpIngestionWithEmbeddedKafka' \
  -Dastra.otel.profile.output=/absolute/existing/directory/otel-http-baseline test
```

The output prefix produces a `.json` file. Run a separate profile using a different prefix and
`-Dastra.otel.profile.recording=true` to also create a `.jfr` file. Timing runs leave recording
disabled; both runs include HTTP client/server work. Default nontransactional HTTP success means producer submission;
the separate delivery assertion is eventual, not an acknowledgment latency measurement.

Add JMH Dependencies

To run it we can use:

Run All Benchmark
```
./jmh.sh
```

Run a single benchmark
```
# All benchmarks within IndexingBenchmark
./jmh.sh IndexingBenchmark

# Only one benchmark within IndexingBenchmark
./jmh.sh IndexingBenchmark.measureIndexingAsKafkaSerializedDocument
```

Run API LOG benchmark
```
./jmh.sh IndexAPILog
```
NOTE: Use JDK 25. If you're running the benchmark locally make sure `astra/benchmarks/api_logs.txt` is present. Else you can run using `java --enable-preview -Djmh.api.log.file=/path/to/file.txt -Xms4g -Xmx4g -jar benchmarks/target/benchmarks.jar IndexAPILog`.

To run it from IntelliJ directly https://plugins.jetbrains.com/plugin/7529-jmh-java-microbenchmark-harness

To find all the JMH supported options use the `-h` flag
```
./jmh.sh -h
```

For example to run a benchmark with async profiler

```
./jmh.sh -prof "async:libPath=/Users/vthacker/async-profiler-2.0-macos-x64/build/libasyncProfiler.so;dir=jmh-output/async-profiler/;output=flamegraph;direction=forward"
```

Format Code Before Committing -
```
mvn fmt:format -f benchmarks/pom.xml
```
