# System properties reference

This is a reference of all available system properties that can be set for a KalDB application, and recommended values.

### kaldb.bulkIngest.producerSleepMs
<tldr>experimental</tldr>
How long KalDB will wait before starting the next bulk batch if the last batch was empty.

```bash
-Dkaldb.bulkIngest.producerSleepMs=50
```

{style="narrow"}
defaultValue
: 50

### kaldb.bulkIngest.useKafkaTransactions
<tldr>experimental</tldr>
The preprocessor can write documents to kafka using transactions.
Enable this to ensure that all documents are written using exactly once semantics 
and all kafka brokers for a partition acknowledge a write. Defaults to false.

```bash
-Dkaldb.bulkIngest.useKafkaTransactions=true
```

## kaldb.concurrent.query
<tldr>experimental</tldr>
The amount of concurrent queries that are permitted at the application level.

```bash
-Dkaldb.concurrent.query=4
```

{style="narrow"}
defaultValue
: ```java
Runtime.getRuntime().availableProcessors() - 1
```

## kaldb.s3CrtBlobFs.maxNativeMemoryLimitBytes
<tldr>experimental</tldr>
Sets the max allowable off-heap consumption of the AWS CRT client.

```bash
-Dkaldb.s3CrtBlobFs.maxNativeMemoryLimitBytes=1073741824
```

{style="narrow"}
defaultValue
: ```java
// Default to 5% of the heap size for the max crt off-heap or 1GiB (min for client)
long jvmMaxHeapSizeBytes = Runtime.getRuntime().maxMemory();
long defaultCrtMemoryLimit = Math.max(Math.round(jvmMaxHeapSizeBytes * 0.05), 1073741824);
```

## kaldb.recovery.maxRolloverMins
<tldr>experimental</tldr>
Maximum allowable time before a recovery task is failed and reintroduced into the processing pipeline. 

```bash
-Dkaldb.recovery.maxRolloverMins=90
```

{style="narrow"}
defaultValue
: 90

## kaldb.query.schemaTimeoutMs
<tldr>experimental</tldr>
Maximum amount of time before timing out individual indexer schema queries and returning the aggregate of returned 
schema.

{style="narrow"}
defaultValue
: 500


## kaldb.mapping.totalFieldsLimit
<tldr>experimental</tldr>
Maximum amount of total fields used by the mapper service for query parsing.

{style="narrow"}
defaultValue
: 2500

## kaldb.mapping.dynamicFieldsLimit
<tldr>experimental</tldr>
Maximum amount of dynamic fields indexed in indexer when building a schema.

Should be lower than kaldb.mapping.totalFieldsLimit to account for required fields and schema fields.

{style="narrow"}
defaultValue
: 1500
