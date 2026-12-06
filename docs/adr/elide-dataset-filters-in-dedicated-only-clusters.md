# ADR 0009: Dataset Filter Elision Using Cluster Policy or Chunk Evidence

## Status

Current state: `Draft`

Discussion thread: `n/a`

Issue: `n/a`

PR: [Dedicated partition optimization #67](https://github.com/kaldb/kaldb/pull/67)

Supersedes: `n/a`

Superseded by: `n/a`

This ADR describes the implementation on the PR branch and compares alternatives. The branch
implements the cluster-wide flag. The content-based design below is a recommendation for review,
not an approved implementation change.

## Motivation

Astra scopes a concrete-dataset search by injecting a Lucene filter equivalent to
`service_name = requested dataset`. A chunk containing only that dataset does not need this
additional filter. Removing it might reduce query work, but the benefit must be measured against
Lucene's existing filter execution and caching.

The difficult part is establishing that the filter is redundant. Dedicated Kafka partitions,
single-dataset chunks, and single-dataset nodes are different properties. A partition can change
assignments over time; a chunk can span an assignment change; a cache node can host chunks for
several datasets. A mistaken optimization can change search results across dataset boundaries.

The current implementation uses an operator assertion covering the entire searchable retention
horizon. This ADR evaluates whether nodes can instead prove eligibility from the contents of each
chunk, including an ingestion-maintained dataset list persisted as JSON.

Terminology: here, a **chunk** is the individual Lucene index and snapshot that a node searches.
A Kafka partition or a logical shard can outlive several chunks. Content evidence should belong
to the particular searchable chunk/index generation, rather than a mutable partition assignment.

## Questions

- Question: Who passes the flag today?
  Answer: The operator sets `clusterConfig.allPartitionsDedicated` in deployment configuration.
  The sample YAML maps `ASTRA_ALL_PARTITIONS_DEDICATED` to that setting, defaulting to false.
  At startup, `Astra` passes it into `AstraLocalQueryService` on index and cache nodes. The local
  service derives `applyDatasetFilter`, which travels through `SearchQuery` to the Lucene query
  builder. Neither the end user nor the query coordinator sends this flag in the search RPC.

- Question: What does the coordinator pass?
  Answer: The requested dataset, query, and the chunk IDs selected through dataset-to-partition
  and snapshot routing. `toNodeSearchRequest` replaces incoming chunk IDs with the coordinator's
  selected IDs before fan-out. In the current flag design, local nodes trust this routing.

- Question: Can each node determine eligibility on its own?
  Answer: Yes, with complete content evidence for each chunk it will search. Current assignment
  metadata, the node's role, or the observation that a node currently holds one dataset does not
  prove the contents of a historical chunk. Prefer a decision per chunk and reader generation;
  a single request can search a mixture of eligible, mixed, and unknown chunks on the same node.

- Question: Is a JSON list containing one distinct dataset sufficient?
  Answer: Only if the list is complete for the exact searchable index and the sole dataset equals
  the requested dataset. A manifest saying `["payments"]` cannot justify dropping the filter
  for a request for `orders`. Missing, malformed, stale, incomplete, or unsupported metadata must
  retain filtering.

- Question: Does chunk evidence replace authorization?
  Answer: No. It proves that a query rewrite preserves dataset selection; it does not establish
  which datasets a caller may access. The current flag requires restricted index/cache gRPC
  access to trusted coordinators. Content verification reduces dependence on correct routing for
  filter elision, but tenant authorization remains a separate concern in every design.

- Question: Which design should be implemented?
  Answer: This remains open. The current flag is the smallest option for deployments that can
  establish its historical invariant. For a general automatic optimization, prefer content
  evidence attached to sealed chunks, initially retaining filters for live and unknown chunks.
  Compare an ingestion-maintained manifest with reader-derived evidence in benchmarks before
  choosing the persistence and live-index design.

## Public Interfaces

The current PR adds `clusterConfig.allPartitionsDedicated`, default false, and the sample
environment variable `ASTRA_ALL_PARTITIONS_DEDICATED`. Index and cache nodes log a startup
warning when enabled. Search RPC shapes and persisted metadata remain unchanged.

The alternatives have different interfaces:

| Design | Configuration / RPC impact | Storage / operational impact |
| --- | --- | --- |
| A. Operator cluster assertion (current PR) | One startup flag; no RPC change | No format changes; operator proves historical routing and restricts local gRPC access |
| B. Coordinator-selected policy | Adds request policy or verifiable evidence | Needs an authenticated trust boundary and a source of reliable chunk evidence |
| C. Node reads assignment metadata | No policy flag required | Consults or caches mutable assignment metadata; insufficient proof by itself |
| D. Ingestion-maintained chunk manifest | Local decision; optional emergency disable switch | Versioned content metadata, ingestion/recovery updates, and snapshot publication rules |
| E. Node derives proof from Lucene reader | Local decision; no policy flag required | Reader inspection and caching; potentially no new persisted format |
| F. Enforced single-dataset chunks | Changes ingestion/chunk allocation behavior | Ownership metadata, rollover/replay rules, and potentially more chunks |
| G. Always retain the filter | No changes | Baseline behavior and performance |

This ADR changes documentation only. It does not introduce a manifest, change an RPC, or select
a migration contract for a future implementation.

## Proposed Changes

### Current implementation and evidence already available

The current path is:

~~~text
operator / environment
  -> config/config.yaml: clusterConfig.allPartitionsDedicated
  -> Astra startup on each INDEX and CACHE node
  -> AstraLocalQueryService constructor
  -> applyDatasetFilter = !allPartitionsDedicated || request.chunkIds.isEmpty()
  -> SearchResultUtils.fromSearchRequest
  -> SearchQuery.applyDatasetFilter
  -> LogIndexSearcherImpl -> OpenSearchAdapter.buildQuery
~~~

The flag is static for each process and requires a restart to change. Operators should configure
it consistently across index and cache nodes. A mixed configuration keeps filtering on some
nodes and omits it on others; it is safe only if the invariant required by every enabled node
actually holds.

The coordinator routes a concrete dataset to partitions, snapshots, and chunk IDs. Local requests
without chunk IDs instead search chunks overlapping the time range, so they retain the filter
even with the flag enabled. Explicit user-authored `service_name` clauses remain unchanged.
Wildcard dataset selectors retain their existing behavior.

The operator assertion must cover all live and retained searchable chunks. Current dedicated
assignments alone are insufficient. Partition reuse is safe for this design only after chunks
from the previous dataset are no longer searchable. Local gRPC callers must be trusted: the
service does not authenticate coordinators or validate chunk ownership.

The repository already has a possible persistence path for content evidence:

- `ReadWriteChunk` is shared by indexing and recovery. It becomes read-only before final merge,
  commit, and snapshot upload.
- `snapshotToS3` writes `schema.json` with a `ChunkSchema.metadata` string map, currently empty
  at that call site, alongside the Lucene files.
- Cache nodes load that schema both for downloaded snapshots and S3 streaming.
- `SnapshotMetadata` records time range, partition, offsets, and size, but no dataset ownership.
- `ChunkManagerBase` currently passes the same `SearchQuery` policy to all selected chunks.
  An automatic design must move the final eligibility decision to the chunk/searcher boundary.

Relevant code:
[service wiring](../../astra/src/main/java/com/slack/astra/server/Astra.java),
[local policy](../../astra/src/main/java/com/slack/astra/logstore/search/AstraLocalQueryService.java),
[coordinator routing](../../astra/src/main/java/com/slack/astra/logstore/search/AstraDistributedQueryService.java),
[chunk execution](../../astra/src/main/java/com/slack/astra/chunkManager/ChunkManagerBase.java),
[snapshot writing](../../astra/src/main/java/com/slack/astra/chunk/ReadWriteChunk.java),
[cache loading](../../astra/src/main/java/com/slack/astra/chunk/ReadOnlyChunkImpl.java), and
[schema metadata](../../astra/src/main/java/com/slack/astra/metadata/schema/ChunkSchema.java).

### Design comparison

#### A. Operator asserts that the whole cluster is dedicated

**Pros:** Small change; constant-time local policy check; no ingestion bookkeeping, metadata
migration, or query-time metadata lookup. Immediately covers live and historical data when the
operator can prove the invariant.

**Cons:** Safety depends on configuration and historical operational discipline. Cannot optimize
a pure chunk in a generally shared cluster. Current assignments cannot validate the assertion.
A restart is required to change it, and directly supplied wrong-dataset chunk IDs can bypass
dataset scoping unless the service access boundary is enforced.

**Fit:** A narrow optimization for controlled dedicated deployments, with measured benefit and
explicit acceptance of operator responsibility.

#### B. Coordinator passes an optimization decision

The coordinator could attach an elision flag to each local request, or group chunks by policy.

**Pros:** Centralized rollout and routing decisions; data nodes need less configuration; policy
could vary by request or by selected chunk group.

**Cons:** Moving the flag does not create proof. If based only on current partition assignments,
the same historical-data problem remains. A single request flag is unsafe for mixed chunk
eligibility. New RPC behavior, request validation, and an authenticated coordinator boundary are
needed if the decision is trusted without local verification. Incorrect or stale evidence can
affect many nodes.

**Fit:** Useful only if the coordinator already has authoritative, generation-bound content
evidence. If nodes possess that evidence themselves, sending an additional boolean adds little.

#### C. Each node infers purity from assignments or node state

A node could consult `usingDedicatedPartitions`, partition assignments, or its current chunk list.

**Pros:** Appears to remove manual configuration; current assignment metadata already exists;
decisions can be computed locally from a metadata cache.

**Cons:** None of these observations proves the contents of every searchable chunk. Assignment
changes, retained snapshots, replay, and cache multiplexing defeat that inference. Remote lookups
also add latency and availability dependencies; caching adds staleness. Checking all selected
chunks is useful only if each chunk already has reliable evidence.

**Fit:** Assignment information can guide routing and hints. It is insufficient as the sole
correctness condition for dropping the filter.

#### D. Track datasets during ingestion and persist chunk content metadata

Each writer records the canonical dataset values represented by its chunk. A cache node loads
the persisted evidence and makes the final decision locally.

**Pros:** Proves actual content rather than intended routing; works for pure chunks in shared
clusters; survives partition reassignment when bound to the immutable snapshot; no remote lookup
on the query path. Index and cache nodes can choose independently using the same evidence.

**Cons:** Requires complete ingestion-path coverage, recovery support, concurrent publication
rules, and handling of old or damaged metadata. A stale singleton is dangerous. Live chunks are
harder because a second dataset can arrive while a query is acquiring its reader. Persisting the
metadata consistently with index files is more work than simply writing a list periodically.

**Fit:** Preferred persisted-evidence option for a general automatic optimization. Start with
sealed chunks so immutability makes the evidence boundary easier to establish.

#### E. Inspect the acquired Lucene reader

A node could derive the distinct indexed `service_name` values from the actual reader it will
search, caching the result for that reader's lifetime.

**Pros:** Evidence naturally follows the searchable reader generation. No ingestion state machine
or separate JSON format is needed, and old snapshots may be eligible after inspection. Avoids
manifest/index divergence.

**Cons:** Must prove that every live document has the field; observing one term alone does not
prove that documents with missing fields are absent. Deleted documents and legacy schema
semantics need conservative handling. Reader reopen, merge, and eviction invalidate cached
evidence. Cold or streaming readers may incur additional I/O. Inspecting on every query could
cost more than the filter saves.

**Fit:** A strong alternative to benchmark against a manifest, especially for sealed readers.
Prefer inspection once per reader and conservative fallback when completeness cannot be proved.

#### F. Enforce single-dataset chunks during ingestion

Writers could refuse mixed-dataset writes or roll over before a different dataset is accepted.
Another variant maintains separate active chunks by dataset and partition.

**Pros:** Purity becomes an enforced storage property rather than an assertion. Ownership metadata
can be simple, and future chunks can support local decisions without retaining full dataset sets.

**Cons:** Changes ingestion behavior, chunk allocation, rollover, and recovery. Frequent dataset
transitions can create many small chunks, increasing files, snapshots, memory, and query fan-out.
Routing/reassignment and in-flight Kafka records still require careful coordination. Historical
chunks remain unknown unless inspected or rebuilt.

**Fit:** Appropriate if physical dataset separation is a broader product goal. Too much ingestion
change solely to avoid a query filter without evidence of a substantial benefit.

#### G. Keep the filter everywhere

**Pros:** Simplest correctness model; no additional metadata, synchronization, configuration,
or migration. Provides the reference result for validating every optimization.

**Cons:** Keeps whatever cost the filter contributes. Gives up a potential optimization for
known-pure chunks.

**Fit:** Default and fallback. If measurements show little improvement, this is the preferred
decision regardless of the feasibility of the other designs.

### Detailed evaluation of the JSON proposal

A complete set of distinct datasets would work, but an unbounded set is unnecessary if the only
question is whether a chunk is pure. The proposed bounded state is:

~~~text
UNKNOWN       content coverage is not established; retain filter
EMPTY         no represented documents; never infer ownership from an empty set
SINGLE(A)     every represented document has canonical dataset A
MIXED         more than one dataset observed; retain filter
~~~

A full set also supports diagnostics, dataset discovery, and potential chunk pruning by membership,
at the cost of memory and manifest size growing with dataset cardinality. The bounded state keeps
only enough information for filter elision; once MIXED, it cannot identify all represented datasets
or support membership pruning. Choose a full set only if those additional uses justify its cost.

Once a chunk is MIXED, it can remain MIXED even if deletions later leave one dataset. That loses
an optimization but preserves correctness and bounds memory independently of dataset cardinality.
UNKNOWN must not be promoted to SINGLE merely by observing subsequent writes. An exhaustive
inspection or a fresh chunk is needed to establish coverage.

For a concrete requested dataset D:

~~~text
omitInjectedDatasetFilter =
    evidence is complete for the acquired reader/index generation
    AND evidence is SINGLE(D)
~~~

Every other state retains the injected filter, including SINGLE(A) when A differs from D.
Returning an empty result directly for a proven owner mismatch is a possible separate optimization;
initially keep normal filtering to preserve query and snapshot-coverage behavior.

An illustrative sealed-chunk manifest could contain:

~~~json
{
  "version": 1,
  "chunkId": "chunk-123",
  "indexCommitGeneration": 42,
  "maxOffset": 12345,
  "complete": true,
  "state": "SINGLE",
  "dataset": "payments"
}
~~~

This is a proposed logical format, not a new contract. Neither a dataset count nor a boolean
`dedicated` is enough: retain the owner identity and evidence of completeness. Generation and
offset fields are useful bindings but do not establish truth unless the writer enforces their
relationship to the uploaded index.

**Separate JSON versus existing schema.json:** Prefer evaluating the existing metadata map first,
since the snapshot and both cache-loading paths already carry it. Use a versioned, validated
representation if that map is chosen. A distinct `datasets.json` gives the content contract a
clear schema and lifecycle, but adds an object to publication, completeness checks, streaming
loads, copying, and cleanup. Encoding the same facts in Lucene commit metadata is another option
that may strengthen generation binding; it needs evaluation against the snapshot-loading paths.

### Correctness requirements for content evidence

1. **Use the indexed dataset identity.** Derive values at the canonical document-building boundary.
   The current builder obtains `service_name` from span tags or `DEFAULT_INDEX_NAME`, then writes
   both the service-name field and `_index`. Routing labels or schema field names are insufficient.
   Unsupported or missing identities must retain filtering unless canonicalization establishes
   exactly what was indexed.
2. **Cover all writers.** Normal indexing, recovery/replay, and any direct writer must participate.
   A conservative over-approximation is safe: recording a second dataset for a rejected document
   loses an optimization. Omitting a successfully indexed document from the evidence is unsafe.
   `LuceneIndexStoreImpl.addMessage` currently catches some indexing errors internally, so
   bookkeeping added only after a void method returns cannot assume that a document was accepted.
3. **Bind to visibility.** For sealed chunks, stop and drain writes, finalize/commit the index,
   freeze the evidence for that commit, and publish the complete snapshot before advertising it.
   Verify writer/rollover synchronization; a read-only flag alone is not proof that in-flight
   writes have drained.
4. **Handle live transitions atomically.** A query must not use SINGLE(A) with a reader that can
   already see dataset B. Revoke eligibility before B becomes visible, and publish reader and
   evidence coherently. Periodically flushing JSON or using an independently concurrent set does
   not solve this race. Initially keep filtering for live chunks.
5. **Carry evidence through the lifecycle.** Recovery recomputes or conservatively preserves it.
   Snapshot retry, full download, streaming load, and cache reassignment validate chunk identity
   and generation. Missing, partial, malformed, or unknown-version evidence retains filtering;
   existing unreadable-index handling still applies independently.
6. **Decide per chunk.** A node may omit the injected filter for one pure matching chunk and retain
   it for another. Chunk-ID-free requests can become safe for this design if every searched chunk
   applies its own verified rule; the current flag implementation must keep its existing guard.
   Do not mutate the shared SearchQuery while chunks execute in parallel. Derive the effective
   filter policy locally from the evidence bound to the acquired searcher.
7. **Keep user query semantics.** Preserve explicit service-name clauses, selector validation,
   wildcard behavior, aggregation results, and requested/fulfilled snapshot accounting.

### Recommendation and decision criteria

Keep the current flag documented as option A while this ADR remains draft. Do not reinterpret it
as evidence derived from content.

For an automatic design, compare D and E with G as the baseline. Prefer per-chunk proof and
sealed chunks initially; this removes the need for cluster-wide historical purity for those
chunks. If D wins, prefer bounded purity/owner metadata carried through the existing snapshot
schema path unless a separate manifest offers a material lifecycle advantage. Treat live-index
optimization as a subsequent decision requiring reader/evidence synchronization.

Choose based on measured query savings, ingestion cost, snapshot/load overhead, and the ability
to fail conservatively. Do not combine an unsafe operator override with a missing-manifest fallback
and describe that combination as content-verified.

## Compatibility, Deprecation, and Migration Plan

For A, the new configuration defaults to false. Enabling it requires proving the historical
dedicated-only invariant, restricting local gRPC access to trusted coordinators, configuring index
and cache nodes consistently, and restarting them. Disabling it restores filtering. There is no
stored-data migration.

For D, a proposed rollout first writes evidence while continuing to filter, then validates it in
shadow mode on readers, and finally enables elision for verified sealed chunks. Old snapshots,
old writers, missing metadata, and unsupported versions retain filtering. Backfill is optional
for performance and must use exhaustive content inspection; do not infer owners from current
assignments. An older component that rewrites a snapshot must not preserve an unverified proof.
Rollback restores filtering without making data unsearchable.

For E, cache proof by reader identity and invalidate it on reopen/merge. A failure to inspect
retains filtering. No persisted-format migration is inherently required.

The final compatibility contract, treatment of the current flag, and any proto/schema changes
remain implementation decisions to approve after selecting the design.

## Test Plan

- Establish the baseline cost with and without the injected filter on pure, mixed, and historical
  chunks; include cold/warm readers, S3 streaming, concurrency, selectivity, and aggregation queries.
  Measure latency distributions, CPU, ingestion throughput, and snapshot/cache-load overhead.
- For A, verify default false, startup wiring on index/cache nodes, chunk-ID-free fallback, and
  preservation of explicit user clauses and dataset validation.
- For D/E, compare results with always-filtered execution for EMPTY, SINGLE(A), MIXED, and UNKNOWN.
  Include a request for B targeting an A-only chunk and one node hosting A-only, B-only, and mixed
  chunks. Test both explicit chunk IDs and time-range selection.
- Exercise canonical defaults, rejected documents, all ingestion paths, recovery replay, partition
  reassignment, and chunks spanning assignments.
- For manifests, inject crashes before/after commit, metadata write, upload, and snapshot
  publication. Test stale generations, wrong chunk IDs, absent files, malformed data, unsupported
  versions, retry, and old/new writer-reader combinations.
- Before any live optimization, deterministically interleave a query acquiring a reader with the
  first document from a second dataset becoming visible. Verify that no cross-dataset result is
  introduced. Run equivalent tests through recovery and reader refresh.
- For reader inspection, include missing fields, deleted documents, reopened readers, merges,
  cache eviction, and streaming I/O failures. Unknown coverage must retain filtering.
- Preserve aggregation and snapshot-coverage accounting; an optimization must not hide errors or
  mark an unfulfilled snapshot successful merely because it was skipped.

## Documentation Plan

Keep this ADR as the single design record for the decision. Update the configuration reference
and sample configurations if the flag's meaning or replacement changes. If content metadata is
selected, document its format, completeness rules, recovery behavior, and conservative fallback,
including any proto comments and sample changes required by the implementation.

## Rejected Alternatives

For the current narrow proposal, B through F are alternatives rather than accepted changes.
C is rejected as a standalone correctness proof. B is deferred unless authoritative evidence and
an appropriate coordinator trust boundary exist. D and E are candidates for automatic local
decisions, pending benchmarks and lifecycle design. F is deferred unless physical dataset
separation is independently required. G remains the default and fallback for every option.

## Consequences

The current flag offers a small implementation with substantial operator responsibility.
Content-based designs move that responsibility into executable, testable correctness rules and
can optimize pure chunks in shared clusters. Their cost is lifecycle complexity or reader
inspection, and live chunks require particularly careful synchronization.

A one-element JSON list can support the optimization, but the decisive properties are completeness,
owner equality, and binding to the searched index. The JSON representation alone supplies none of
those guarantees. The recommended next step is to measure D and E on sealed chunks before making
a broader storage or ingestion change.
