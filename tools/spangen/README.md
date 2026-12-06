# Span generator

Generate a KalDB trace span locally and print it as JSON. The console and noop reporters do not
send data to a server.

From `tools/`, run the tests and generate a span:

```sh
go test ./...
go run ./spangen -one-off -name example -start-micros 1700000000000000 \
  -duration-micros 1000 -string-tag service_name:example -int-tag attempts:2
```

To build a binary from `tools/`:

```sh
mkdir -p ../.superpowers/bin
go build -o ../.superpowers/bin/spangen ./spangen
```

The Go module is `github.com/kaldb/kaldb/tools`; `go.mod` pins the existing protobuf runtime to
v1.33.0. Tags use the canonical `SchemaFieldType` and `IndexSignal` enums. Scalar tags request
dynamic indexing; binary tags carry `DO_NOT_INDEX`, matching the Java span formatter.

## Regenerate protobuf bindings

The canonical sources are `kaldb/src/main/proto/schema.proto` and `trace.proto`. Generate both
together; the trace binding imports the schema binding. Run these commands from the repository
root with `protoc` installed (the checked-in output was generated with protoc 28.1):

```sh
mkdir -p .superpowers/bin
GOBIN="$PWD/.superpowers/bin" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.33.0
protoc -I kaldb/src/main/proto \
  --plugin=protoc-gen-go=.superpowers/bin/protoc-gen-go \
  --go_out=tools --go_opt=module=github.com/kaldb/kaldb/tools \
  kaldb/src/main/proto/schema.proto kaldb/src/main/proto/trace.proto
```

Do not edit generated descriptor bytes by hand. After regeneration, run `go test ./...` from
`tools/` and include both generated packages with the source changes.
