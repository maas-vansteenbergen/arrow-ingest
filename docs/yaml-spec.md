# YAML configuration design specification

## Vision

Describe ingestion explicitly and make configuration failures actionable.

Users should be able to correct configuration errors without understanding
the implementation. Clear, safe errors at the public interface take priority
over exposing validation internals.

## Scope and authority

This document defines the YAML configuration contract within the
[framework design](../DESIGN_PLAN.md). The
[configuration reference](./configuration-reference.md) describes currently
implemented settings and behavior; the [roadmap](../ROADMAP.md) tracks work
needed to meet this contract.

## Core contracts

1. YAML is the configuration boundary
   - YAML is the sole supported ingestion entry point, including Python calls
     that supply a YAML path.
   - All configuration passes through Pydantic before component construction
     and execution.
   - Runtime components consume validated settings, not raw YAML mappings.

2. Configuration is explicit
   - Choices that determine ingestion semantics, such as merge strategy,
     must be explicit and have no default.
   - Operational tuning settings, such as batch size, may have documented
     defaults. These settings must be configurable and their values validated.
   - Defaults apply to omitted settings, not invalid supplied values.
   - Optional settings have documented absence behavior. Omitted, null, and
     empty values are distinct; optional does not imply nullable or empty.
   - Unknown configuration fields and unsupported combinations are errors.
     User-defined maps such as headers have their own entry rules.
   - Invalid values are not silently corrected, ignored, or replaced.
   - Relative local paths resolve against the YAML file's directory. Special
     values such as DuckDB's `:memory:` retain their documented meaning.

3. Validation precedes execution
   - Component models validate their own settings; composed models validate
     cross-component compatibility, including cursor and merge combinations.
   - Static configuration failures stop ingestion before source or destination
     access. Required credentials are checked before requests or destination
     changes.
   - Data-dependent checks remain runtime checks. A runtime failure does not
     by itself guarantee an unchanged destination.

4. Failures are clear and safe
   - Errors identify the configuration file, affected field or combination,
     and what must change. Field paths use YAML names, not internal classes.
   - File access, YAML syntax, configuration validation, and runtime failures
     remain distinguishable. Include line and column where reliably available.
   - Independent field validation errors are reported together.
   - Expected configuration failures produce concise CLI errors and a nonzero
     exit status, without a traceback by default. Python callers receive an
     exception, not a success-shaped result.
   - Diagnostics never expose credentials or dump configuration values
     indiscriminately.
   - Supplied values stay hidden. Errors for enumerated settings list the
     supported choices instead.

## Error message writing style

Follow the [Microsoft Writing Style Guide](https://learn.microsoft.com/style-guide/welcome/)
and the general writing principles in Microsoft's
[error message guidance](https://learn.microsoft.com/windows/win32/uxguide/mess-error),
adapted to CLI and Python interfaces.

- State the problem, then give a specific corrective action when known.
  Avoid vague messages such as "Invalid configuration."
- Use plain language, short sentences, and consistent YAML terminology.
  Avoid implementation jargon, unexplained error codes, and redundant detail.
- Use a neutral, respectful tone. Do not blame the user, joke, or add
  unnecessary apologies, "please," exclamation marks, or all caps.
- Name the affected field and its constraint. Suggest only fixes supported
  by the available facts; do not guess the cause or promise recovery.
- Use sentence case and normal punctuation. Keep field names and allowed
  values exact, and never include secret values in examples or suggestions.

For example: `connector.request.retries: Enter an integer greater than or equal to 0.`

## Validation boundary

Pydantic enforces the configuration contract; its defaults, coercions, and
raw error formatting do not define the user experience.

- Configuration models belong to their components. Validation does not access
  external systems or duplicate runtime data checks.
- The public interface translates Pydantic failures into the diagnostics
  defined here without suppressing failures or losing relevant field context.
- YAML parsing and file access errors follow the same diagnostic principles,
  even though they occur outside Pydantic.
