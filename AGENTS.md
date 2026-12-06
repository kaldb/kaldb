# AGENTS.md

This file provides guidance to coding agents working in this repository.

## Pull Request Merge Policy

- Never merge a PR into the main/default branch (`kaldb-main`, `main`, or `master`), locally or on GitHub. Final PR merges are performed by the user.
- Do not enable auto-merge or push changes directly to the main/default branch. Keep changes on feature branches and leave PRs open for the user to merge.
- Interpret "merge with main" as updating the PR's feature branch from the main/default branch, not as permission to merge the PR into main.
- This policy takes precedence over skill workflows that suggest merging or finishing a branch.

## GitHub PR CI Completion Policy

- After every push to a GitHub PR, record the pushed commit SHA and monitor all applicable build and test checks for that exact commit. A successful push or passing local tests does not complete the task.
- Wait for queued and running checks to finish before handing the task back. Inspect failures, diagnose their root cause, implement fixes, run relevant local validation, commit and push the fixes, and repeat until the latest PR commit has passing CI.
- Authorization to push a PR change includes monitoring and repairing CI failures on that PR. Continue without asking for routine confirmation; respect sandbox approvals and any separate restrictions on destructive actions, production changes, and PR merges.
- Do not disable or weaken checks, skip failing tests, or repeatedly rerun unexplained failures to obtain a green build. Investigate flaky failures and track unresolved root causes.
- Verify the PR head SHA still matches the commit whose checks passed before reporting success. Report the commit and check results with a link to the PR or workflow run.
- If an external outage, missing credentials, or another blocker prevents completion, report the evidence and what is needed to proceed. Do not describe pending, failed, cancelled, or unexpectedly missing checks as green.

## Local Development Permissions

- Routine local Docker/Compose commands, local read-only inspection, GitHub CLI (`gh`) commands, Maven builds/tests, and Git fetch are preapproved when needed for the current task. Use the local Docker context; remote or production operations need explicit authorization.
- Project command rules live in `.codex/rules/development.rules`. Codex loads these rules for a trusted project on restart; they do not override managed security restrictions or authorize unrelated actions.
- Keep permanent configuration in versioned files with checkout-relative paths. Store local tool output and scratch files under this repository's ignored `.superpowers/` directory instead of external temporary directories.
- Permission to run `gh` does not authorize merging PRs, enabling auto-merge, or using `gh api` or another route to bypass the Pull Request Merge Policy.

## Design Documentation and ADRs

- Keep design documents and architecture decision records together in `docs/adr/`, using `docs/adr/adr_template.md`. Do not create another ADR or design-document folder.
- The ADR is the design document: include the motivation, proposed design, alternatives, compatibility considerations, and validation approach in that one file. Update the existing ADR for the same decision instead of creating duplicates.
- Do not create or commit separate implementation plans, implementation walkthroughs, execution logs, or task-tracking documents. Keep implementation planning in the conversation.
- Local Superpowers artifacts belong in ignored `.superpowers/` or `docs/superpowers/` directories and must not be force-added to Git. Keep useful design decisions in `docs/adr/`.
- These conventions override skill defaults that request separate design/implementation documents or commits of planning artifacts. Continue updating user-facing API, configuration, and operational documentation when behavior changes.

## Building and Running

### Building the Project
```bash
# Build the entire project
mvn clean install

# Build without running tests
mvn clean install -DskipTests
```

### Running Tests
```bash
# Run all tests
mvn test

# Run a specific test
mvn test -Dtest=KaldbTest

# Run a specific test method
mvn test -Dtest=KaldbTest#testDistributedQueryOneIndexerOneQueryNode
```

## Development Environment

### Docker Compose
KalDB is designed to be run with multiple components working together. The easiest way to set up a development environment is using the provided Docker Compose file:

```bash
# Start all services defined in docker-compose.yml
docker build -t kaldb/kaldb:local .
docker-compose up
```

This will start all required dependencies (Zookeeper, Kafka, S3Mock, OpenZipkin) and the KalDB services (Preprocessor, Index, Manager, Query, Cache, Recovery).

### Configuration
Configuration is managed through YAML files and environment variables. The main configuration file is in `config/config.yaml`. All settings can be overridden by environment variables, as shown in the Docker Compose file.

To run KalDB with a specific config:
```bash
java --enable-preview -jar kaldb/target/kaldb.jar /path/to/config.yaml
```

## Architecture Overview

KalDB is a cloud-native search and analytics engine for log, trace, and audit data, built on Apache Lucene. The system consists of multiple services that work together:

1. **Preprocessor** (port 8086): Handles data ingestion, schema validation, and writes to Kafka
2. **Indexer** (port 8080): Consumes data from Kafka and builds Lucene indexes
3. **Manager** (port 8083): Coordinates between components and handles metadata
4. **Query** (port 8081): Provides API endpoints for searching data
5. **Cache** (port 8082): Manages cached replicas for faster queries
6. **Recovery** (port 8085): Handles data recovery operations

Each component can be run separately using the `NODE_ROLES` configuration option, which makes KalDB horizontally scalable.

### Data Flow:
1. Data is ingested through Preprocessor (or directly to Kafka)
2. Indexer consumes data from Kafka and builds Lucene indexes
3. Data is stored in chunks which can be persisted to S3
4. Manager coordinates replica creation and assignment
5. Query service handles search requests, distributing them across nodes
6. Cache service provides faster access to frequently accessed data

### Key Components:
- **ChunkManager**: Manages data chunks (IndexingChunkManager, CachingChunkManager, RecoveryChunkManager)
- **MetadataStore**: ZooKeeper-based metadata storage for datasets, replicas, schemas, etc.
- **ArmeriaService**: HTTP/gRPC server for all components
- **BlobStore**: Interface for S3 storage
- **FieldRedaction**: Manages field-level redaction for sensitive data

## API Compatibility
- KalDB provides OpenSearch/Elasticsearch API compatibility for easy integration with tools like Grafana
- Zipkin API for tracing support

## Testing
KalDB has comprehensive unit tests and integration tests. The main classes involved in testing are:
- TestKafkaServer and TestingZKServer for local test dependencies
- KaldbTestExecutionListener for JUnit test setup
- S3MockExtension for S3 mock testing

## Repository-Specific Coding Guidance

# Superpowers Customizations

## Review Step Requirements
Whenever performing a self-review or using the code-reviewer agent, always verify:
- [ ] Documentation: Ensure all new public methods have JSDoc/Docstring comments.
- [ ] Security: Check for hardcoded secrets or unvalidated user input.
- [ ] Performance: Verify no O(n^2) loops were introduced in critical paths.
- [ ] Formatting: Move static methods to top of the class file so they are easier to read.
- [ ] Do not add one-line helper functions or wrappers unless they provide meaningful abstraction, reuse, or clarity. Inline simple one-line behavior by default.
- [ ] Prefer concise Java code. 
- [ ] Use Java records for simple immutable data carriers when they fit the problem.
- [ ] Prefer updating existing code for the current request instead of preserving backwards compatibility by default. If the change touches a core API, storage format, or other compatibility-sensitive behavior, ask the user before keeping or adding backwards-compatible behavior.
- [ ] Prefer fewer files where possible. Do not create new files for very small helper classes or tiny abstractions unless a new file materially improves readability, ownership, or reuse.
- [ ] When adding unit tests, prefer extending an existing relevant test file instead of creating a new test file when the new coverage naturally belongs there.
- [ ] Documentation: If we add new config to config.proto or other proto modifications, ensure documentation is also updated at the same time. 
- [ ] Ensure, all proto fields have associated comments on what they do and how to set them. Also, ensure sample config files are updated when proto files are updated.


