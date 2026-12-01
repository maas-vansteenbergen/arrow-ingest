# Roadmap

This roadmap tracks planned work and open decisions. See
[DESIGN_PLAN.md](./DESIGN_PLAN.md) for the architecture,
[README.md](./README.md) for current capabilities, and
[CHANGELOG.md](./CHANGELOG.md) for release history and known limitations.

The roadmap records detailed tasks and questions so they aren't overlooked.
Items are a reminder of work to consider, not a commitment to implement them
exactly as written. Revisit priorities, decisions, and milestones as the
project evolves.

## 0.2.0: Configuration contract and user experience

- Completed: established the tested YAML contract and reference; added project
  setup guidance, task-oriented examples, Python usage and troubleshooting
  guidance; documented compatibility expectations and validated published
  examples in CI.

- [ ] Release 0.2.0 with the existing configuration contract and user
  documentation.

## 0.3.0: Architecture and REST connector refactor

Define the shared design and use an end-to-end REST refactor to test it. Design
for the breadth of REST API needs without committing to implement every feature
or adopting another framework's runtime model. Keep the Arrow and orchestration
boundaries.

 - Architecture and shared contracts
 - [ ] Formalize the framework architecture, including runtime concepts,
       behavioral capabilities, and component design documents.
 - [ ] Align module boundaries with the framework architecture. Move cursor
       contracts and behavior into connector-specific capability modules and
       remove them from framework contract modules.
 - [ ] Align merge types and configuration with target-specific merge
       capabilities. Move MergeStrategy, MergeConfiguration, and SCD2-related
       types into dedicated merge modules and remove them from framework
       contract modules.
 - [ ] Add a transformation protocol to the framework contracts and define
       the transformation boundary. Transformations must consume and emit
       Arrow streams without expanding the framework runtime model.
 - [ ] Define component responsibilities and shared contracts; separate
       configuration parsing and validation from execution without adding a
       pipeline runtime abstraction.
 - [ ] Preserve the documented configuration contract and choose the simplest
       suitable validation approach, including whether Pydantic's validation
       benefits justify its dependency and coercion behavior.
       
- Shared design and configuration
  - [ ] Define component responsibilities and shared contracts; separate
    configuration parsing and validation from execution without adding a
    pipeline runtime abstraction. Preserve the documented configuration
    contract and choose the simplest suitable validation approach, including
    whether Pydantic's validation benefits justify its dependency and coercion.
  - [ ] Specify the explicit cursor and watermark contract, including merge
    interactions, source assumptions (ordering, ties, boundaries, and late
    arrivals), unsupported cases, and recovery behavior.
  - [ ] Define the REST response-shaping boundary and how it differs from
    general transformations planned for 0.4.0.

- REST design and implementation
  - [ ] Inventory REST API capabilities, using
    [dlt's REST configuration](https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api/basic#source-configuration)
    as a reference. Classify each as supported, accommodated but deferred, or
    out of scope; choose representative APIs and document the selected scope.
  - [ ] Refactor the REST connector around the shared design. Implement the
    selected capabilities, reject unsupported configurations, and keep
    deferred capabilities in the backlog. Define safe pagination and
    credential-handling behavior.

- Compatibility, testing, and documentation
  - [ ] Preserve documented YAML and Python behavior or document breaking
    changes and migration guidance.
  - [ ] Test selected REST behavior, cursor boundaries and replay, diagnostics
    for secret exposure, representative connector-target-merge combinations,
    and failure and retry paths using controlled data.
  - [ ] Document supported behavior, assumptions, limitations, and tested
    examples.

- Release criteria
  - [ ] Release 0.3.0 when the design, selected REST capabilities,
    compatibility guidance, documentation, and non-production validation are
    complete.

## 0.4.0: Declarative transformations

Define and implement general ingestion transformations using Polars internally
and Arrow streams at the public boundary. Keep complex business logic,
analytical modeling, aggregation, and cross-dataset joins out of scope.

- [ ] Define supported declarative selection, renaming, casting, derivation,
  and filtering, including ordering, nulls, errors, and streaming or
  materialization limits. Keep REST response shaping distinct from general
  transformations; any escape hatch must be Polars-specific.
- [ ] Define the transformation configuration and schema contract, including
  interactions with cursors, merge keys, tracked fields, and SCD2 fields.
- [ ] Implement transformations with Polars internally and Arrow streams at
  the boundary; preserve behavior when transformations are not configured.
- [ ] Test supported operations and representative cursor and merge
  interactions, then document execution order and limitations.

- Release criteria
  - [ ] Release 0.4.0 when design, implementation, tests, and documentation are
    complete.

## Unscheduled capability backlog

Prioritize these separately from 0.3.0 and 0.4.0. The REST inventory may select
some of them for 0.3.0; retain the rest until scheduled.

- Additional REST capabilities
  - [ ] Add cursor and next-link pagination, rate limits, API-key
    authentication, and Basic authentication if not selected for 0.3.0.
  - [ ] Define and test secret redaction for diagnostic output, including
    OAuth credentials and tokens.

- Typed CSV ingestion
  - [ ] Define YAML configuration for a local CSV connector with an explicit
    declared Arrow schema.
  - [ ] Implement CSV ingestion using the declared Arrow schema.
  - [ ] Add behavior tests for typed CSV parsing, null handling, and invalid
    values.
  - [ ] Document typed CSV ingestion, declared schemas, and parsing failures.
  - [ ] Add a configuration example for a typed CSV load.

- OAuth 2.0 client-credentials authentication
  - [ ] Define YAML configuration for OAuth 2.0 client-credentials
    authentication using environment-backed secrets.
  - [ ] Implement client-credentials token acquisition and reuse for REST
    requests.
  - [ ] Add failure-path tests for OAuth 2.0 client-credentials authentication.
  - [ ] Document OAuth 2.0 client-credentials configuration and safe secret
    handling.
  - [ ] Add a configuration example for a REST load with OAuth 2.0
    client-credentials authentication.

- Operational visibility without orchestration
  - [ ] Define load-result, log, metric, and failure-field semantics, including
    what row counts mean for each merge strategy and how unchanged SCD2 rows
    are reported. Decide which fields are available and which are deferred.
  - [ ] Emit structured logs for troubleshooting.
  - [ ] Emit metrics for load monitoring.
  - [ ] Emit load statistics for troubleshooting.
  - [ ] Document observability output and integration patterns for logs,
    metrics, and load statistics.
  - Scheduling, orchestration, lineage, auditing, and governance remain the
    responsibility of dedicated external systems and destination metadata.

## Production-pilot stage

Plan this stage independently of a release version. Define the pilot and its
safety constraints before loading production data. Open decisions are not
settled by this checklist: document the chosen scope, assumptions, and
trade-offs, then implement and test what the pilot requires.

- [ ] Select representative workloads and destinations, define measurable
  acceptance and reconciliation criteria, and decide which edge cases are in
  scope (such as schema changes, deletions, late arrivals, and multiple
  versions per key). Prioritize any required CSV or OAuth capabilities.
- [ ] Validate incremental correctness, replay, failure recovery, and the
  concurrency policy for relevant targets before production use.
- [ ] Set workload and resource limits; measure representative paths and
  confirm that operational results and diagnostics meet pilot needs.
- [ ] Once prerequisites and criteria are met, run a controlled pilot,
  reconcile results, exercise agreed recovery scenarios, and feed findings
  into later release criteria.

## Post-pilot reliability and stable-release readiness

This is the highest-priority roadmap after the production-pilot stage. Complete
it before expanding the capability surface beyond the 0.4.0 scope.

- [ ] Define the stable public API, compatibility guarantees, deprecation
  policy, and migration guidance.
- [ ] Stabilize operational diagnostics and document common failure
  investigation.
- [ ] Strengthen CI and packaging confidence: validate published examples,
  track coverage, test the built wheel in a clean environment, and verify
  supported Python versions against the artifact.
- [ ] Establish representative performance and reliability baselines, adding
  regression checks only where measurements are stable and useful.
- [ ] Set first-stable-release acceptance criteria from pilot results,
  documentation, compatibility, and operational evidence; release a beta only
  after they are met.

## Post-pilot capability backlog

- [ ] Evaluate advanced cursor correctness: timestamp and tuple watermarks,
  tie-breakers, and lookback policies.
- [ ] Before implementing opaque cursors, define supported user-provisioned
  destination locations and configuration, checkpoint recovery, and how
  checkpoint updates coordinate with successful writes, failures, retries, and
  replay. Preserve the design plan's visibility and abstraction boundaries.
- [ ] Add additional source connectors: JSON Lines and ADBC.
- [ ] Evaluate and add destination support: ADBC targets, Iceberg and Delta,
  and Parquet dataset-directory mode.
- [ ] Document, test, and publish task-oriented guides for each capability
  before treating it as supported.
