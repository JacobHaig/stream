# Kafka options in the editor, 2026-12-21

Follow-up to [E4](2026-12-20-kafka-proven.md), under ADR-0045.
Branch `codex/editor-kafka`.

## What changed

After choosing a profile and topic, set the limits and headers on the
Kafka step. Empty controls leave the argument out of SQL. The defaults
are 100,000 records, 32 MiB and no headers. Each field uses
`kafka.ParseOptions` so the editor reports the source's error at the
control. The topic help explains that every record has a `timestamp`.
Kafka always supplies it and manages client reuse itself.

The step query, preview and saved SQL use the same named arguments.
When editing existing SQL the editor changes just the affected literals
or adds or removes their arguments. It keeps the order, comments and
spelling of untouched options.

## Tests

- `TestKafkaOptionValidation` checks the field errors, minimum limits,
  timestamp and optional headers against the offline schema.
- `TestKafkaOptionRoundTrip` adds, changes and clears all three options,
  checks the step query, saves a project and compares the file and
  reloaded SQL byte for byte. `TestKafkaWrittenOptions` edits a call
  with mixed case, reordered options and a comment.
- `TestServeEditorNewPipelinesBrowser` creates a Kafka source in Chromium,
  checks defaults and a rejected limit, sets all three options, connects
  a streaming table, checks the SQL, saves, deploys and reopens the step.

## Limits

The browser uses an offline profile. It checks that the service accepts
the deployment and assigns an update ID. Reading records and completing
an update with a broker are covered separately by the E4 service tests.
Repeated names, unknown options and expressions stay in a SQL step.
The SQL binder collects options in a map, so repeated names would
otherwise reach the source as a single value.
