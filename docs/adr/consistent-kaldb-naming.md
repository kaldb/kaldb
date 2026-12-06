# ADR 0010: Consistent KalDB Distribution Naming

## Status

Current state: `Draft`

Discussion thread: `n/a`

Issue: [#84](https://github.com/kaldb/kaldb/issues/84)

PR: `n/a`

Supersedes: `n/a`

Superseded by: `n/a`

The maintainer requested this rename before other changes, superseding the issue's earlier
sequencing preference to wait for all outstanding PRs. The rename is based on kaldb-main;
other feature branches will need to reconcile their paths and identifiers afterward.

## Motivation

The distribution is called KalDB, but its project-owned namespaces, binaries, settings, services,
and documentation still use Slack and Astra identifiers. This makes installation and integration
inconsistent and compounds naming changes in subsequent work. Rename these surfaces together
without changing search, ingestion, or metadata semantics.

## Questions

- Question: What is the canonical namespace?
  Answer: Use com.kaldb for Java and Maven, matching kaldb.com. Java types use Kaldb prefixes;
  user-facing product prose uses KalDB. The core module and executable JAR are kaldb and kaldb.jar.
- Question: Should old configuration and API names be aliases?
  Answer: No. Apply the requested direct rename. Update first-party consumers together and
  document a coordinated upgrade instead of adding alias routes, settings, or duplicate classes.
- Question: What happens to attribution and third-party protocols?
  Answer: Preserve LICENSE, NOTICE, copyright notices, and historical upstream/source links.
  Keep OpenSearch, Zipkin, OTLP, Google protobuf, and other third-party contracts intact.
- Question: Does renaming migrate existing deployment data?
  Answer: No. Existing topic names, bucket names, object IDs, dataset IDs, and configured metadata
  locations are deployment state. Carry those values into the renamed configuration. Changing a
  default namespace or consumer group without carrying the previous value selects different
  state and can cause missing metadata or replay; it is not an automatic migration.

## Public Interfaces

| Surface | New convention |
| --- | --- |
| Java packages / Maven group | com.kaldb |
| Core module / artifact / JAR | kaldb / com.kaldb:kaldb / kaldb.jar |
| Parent / benchmark artifacts | kaldb-parent / kaldb-benchmarks |
| Java types | Kaldb, KaldbConfig, KaldbIndexer, and Kaldb-prefixed supporting types |
| Main/schema proto packages | kaldb.proto / kaldb.proto.schema |
| Ingest/trace Java packages | com.kaldb.proto.murron / com.kaldb.proto.trace |
| Murron / trace proto packages | kaldb.proto.murron / kaldb.proto.trace |
| Local search RPC service | kaldb.proto.KaldbService |
| Manager RPC service | kaldb.proto.ManagerApiService |
| Environment variables | KALDB_* |
| JVM properties / metrics | kaldb.* / kaldb_* where the existing name was branded |
| Project HTTP route prefix | /_kaldb |
| Compose services / DNS names | kaldb_* / kaldb-* |
| Core image repository | kaldb/kaldb |

The protobuf message field numbers, reserved numbers, field names, and metadata JSON layouts stay
unchanged except for explicitly branded application identifiers. Package/service changes alter
gRPC and unframed JSON HTTP method paths even when message payloads remain wire compatible.

## Proposed Changes

Move the core module, Java source/test directories, branded classes, proto source files, resources,
run configurations, documentation instance, and asset filenames to the new names. Update all
references in the reactor, manifests, service loaders, config, gateway, admin UI, scripts, metrics,
dashboards, and first-party API clients. Regenerate protobuf bindings from canonical sources;
never edit encoded generated descriptors as ordinary text.

Rename the diagnostic field emitted for invalid timestamps to kaldb_invalid_timestamp for new
documents. Existing documents retain whichever field was indexed; this rename does not rewrite
Lucene snapshots. Consumers needing uniform historical diagnostic field names must reindex that
data. Standard fields such as service_name, trace_id, _source, and _id remain unchanged.

Docker verification builds locally without publishing. The versioned release workflow targets the
KalDB repository and kaldb-main; credentials and production release execution remain operator
responsibilities. Preserve packaged legal resources and external provenance references.

## Compatibility, Deprecation, and Migration Plan

This is a coordinated breaking naming change. Upgrade internal services and first-party clients
together: old RPC method paths do not coexist with the renamed services. Recompile Java/Go clients
against the new packages. Replace old environment variables, JVM property names, HTTP prefixes,
Maven coordinates, executable paths, Compose service names, metrics queries, and dashboard names.

Before restarting an existing cluster, copy configured resource identities into the new settings:
in particular the ZooKeeper namespace, Kafka topic and consumer group, S3 bucket/prefix, cluster
name, and replica-set names. Preserve existing IDs and plain metadata fields. Back up metadata
before an operational migration; this source change performs no production data rewrite.

Coordinate cache-container replacement with service discovery. The renamed temporary cache
directories are disposable and may require downloads again. Update custom tooling and benchmark
comparison keys that refer to fully qualified Java names. Rollback requires restoring the previous
binaries and matching configuration/client names together.

## Test Plan

- Run the Java 25 clean Maven reactor build/tests and formatter checks with the renamed core path.
- Verify generated descriptors, JAR main classes, test service-loader discovery, logging resources,
  and packaged LICENSE/NOTICE contents.
- Run the regenerated Go span-generator tests against canonical trace/schema protos.
- Validate Compose configuration and build the core, gateway, and load-generator Docker images.
- Start a fresh local stack, provision a dataset, ingest and query data, and exercise OTLP/Zipkin,
  the admin manager API, Grafana, and OpenSearch Dashboards integration paths.
- Check documentation links, instance/build names, and tracked source references. Retained upstream
  attribution and historical source URLs must be distinguishable from current product naming.
- Push a feature PR and monitor the exact head revision's CI through completion.

## Documentation Plan

Update the getting-started commands, configuration reference, metrics reference, API documentation,
developer/agent guidance, deployment examples, and migration guidance in the same PR. Keep this ADR
as the naming and compatibility record.

## Rejected Alternatives

- Rename only visible product prose: leaves confusing executable/API/config identities in place.
- Support both old and new namespaces/settings: adds maintenance and ambiguous rollout behavior
  without maintainer approval for compatibility aliases.
- Rewrite stored data during startup: unsafe scope expansion with no transactional migration
  protocol. Preserve explicitly configured state locations and document required operator choices.
- Change upstream legal attribution or third-party protocol names: unrelated to product naming
  and can violate attribution or client contracts.

## Consequences

New deployments and contributions use one naming convention throughout the distribution.
Existing deployments require coordinated client/configuration changes, and open branches face a
one-time rebase cost. Search/ingestion semantics and payload field layouts remain stable; names
that identify resources or historical document fields still require deliberate migration choices.
