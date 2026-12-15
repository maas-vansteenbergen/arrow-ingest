# Roadmap

This roadmap tracks planned work and open decisions. See
[DESIGN_PLAN.md](./DESIGN_PLAN.md) for the architecture,
[README.md](./README.md) for current capabilities, and
[CHANGELOG.md](./CHANGELOG.md) for release history and known limitations.

The roadmap records detailed tasks and questions so they aren't overlooked.
Items are a reminder of work to consider, not a commitment to implement them
exactly as written. Revisit priorities, decisions, and milestones as the
project evolves.

## 0.3.0: Architecture and REST connector refactor

Define the shared design and use an end-to-end REST refactor to test it. Design
for the breadth of REST API needs without committing to implement every feature
or adopting another framework's runtime model. Keep the Arrow and orchestration
boundaries.

- Architecture and shared contracts
  - [x] Align module boundaries with the framework architecture. Move cursor
    contracts and behavior into connector-specific capability modules and
    remove them from framework contract modules.
 - [x] Align merge types and configuration with target-specific merge
       capabilities. Move MergeStrategy, MergeConfiguration, and SCD2-related
       types into dedicated merge modules and remove them from framework
       contract modules.
 - [x] Add a transformation protocol to the framework contracts and define
       the transformation boundary. Transformations must consume and emit
       Arrow streams without expanding the framework runtime model.

- Configuration parsing and validation
  - Separate YAML parsing and validation from execution without adding a
    pipeline runtime abstraction. Complete one checkbox per small change,
    preserving behavior except for the explicit entry-point change below and
    running affected tests before continuing. Add focused tests and update
    related documentation with each behavior change.
  - [x] Define compatibility expectations for defaults, coercion, unknown
    fields, and validation errors before replacing existing validation.
  - Connector packages
    - [x] Move the Parquet connector into a package with `connector.py`,
      preserving public imports and behavior.
    - [x] Move the REST connector into a package with `connector.py`,
      preserving public imports and behavior.
    - [x] Add Pydantic as a configuration-validation dependency.
    - [x] Add a Parquet connector `config.py` with a Pydantic model; replace
      its configuration validation, keeping data-dependent checks at runtime.
    - [x] Make Parquet read batch size configurable through its configuration
      model, retaining and documenting the existing default and validating
      overrides. Do not use exported runtime constants as configuration.
    - [x] Add a REST connector `config.py` with Pydantic models; replace its
      configuration validation without redesigning REST behavior.
  - Shared target merge package
    - [x] Convert `targets/merge.py` into `targets/shared/merge/`, preserving existing
      public imports through `__init__.py` and keeping behavior unchanged.
    - [x] Move `targets/_upsert.py` to `targets/shared/merge/upsert.py` and update
      internal imports without changing behavior.
    - [x] Move `targets/_scd2.py` to `targets/shared/merge/scd2.py` and update internal
      imports without changing behavior. Keep backend-specific helpers outside
      the merge package unless they belong to merge behavior.
    - [x] Use unprefixed filenames for these cohesive merge modules; document that
      only explicitly exported symbols form the supported public API. Do not
      rename unrelated private helpers or add a strategy class hierarchy.
    - [x] Move shared merge configuration into `targets/shared/merge/config.py` and
      replace its validation with Pydantic before either target composes these
      models. Preserve accepted YAML forms and retain data-dependent runtime
      checks.
  - Target packages
    - [ ] Move the Parquet target into a package with `target.py`, preserving
      public imports and behavior.
    - [ ] Move the DuckDB target into a package with `target.py`, preserving
      public imports and behavior.
    - [ ] Add a Parquet target `config.py` with Pydantic models; reuse shared
      merge configuration and retain data-dependent runtime checks.
    - [ ] Add a DuckDB target `config.py` with Pydantic models; reuse shared
      merge configuration and retain data-dependent runtime checks.
  - Pipeline composition and runner
    - [ ] Make YAML the sole supported ingestion entry point, including Python
      calls that supply a YAML path. Route all configuration through Pydantic
      before component construction; pass validated models internally rather
      than supporting direct mapping-based component construction. Document
      this intentional public API change and migration.
    - [ ] Compose component-owned models in a pipeline configuration model,
      using discriminated unions on `type`. Keep component rules local and
      share models only where their semantics match.
    - [ ] Validate connector-target compatibility in the composed Pydantic
      configuration. Reject destination-derived cursors with `replace` or a
      target without cursor support before opening sources or destinations.
      Test both rejection cases and supported incremental merge combinations.
    - [ ] Extract YAML loading and configuration preparation from the runner.
      Preserve relative-path resolution and validate all configuration before
      opening sources or modifying destinations.
    - [ ] Remove superseded runner validation, including its merge-strategy
      check for destination-derived cursors. Keep component construction,
      cursor coordination, and execution explicit; verify existing valid YAML
      configurations and supported YAML-based entry points still work.
    - [ ] Remove `merge` from the core `Target` protocol and its dependency on
      shared merge configuration. Keep merge settings owned by concrete
      targets; update affected protocol tests without adding a replacement
      merge-inspection property or capability flag.

- REST design and implementation
  - [ ] Inventory REST API capabilities, using
    [dlt's REST configuration](https://dlthub.com/docs/dlt-ecosystem/verified-sources/rest_api/basic#source-configuration)
    as a reference. Classify each as supported, accommodated but deferred, or
    out of scope; choose representative APIs and document the selected scope.
  - [ ] Make a shared design that should easily encompass the wished for features
    without adding pipeline runtime abstractions.
  - [ ] Refactor the REST connector around the shared design. Implement the
    selected capabilities, reject unsupported configurations, and keep
    deferred capabilities in the backlog. Define safe pagination and
    credential-handling behavior.

- Compatibility, testing, and documentation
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
