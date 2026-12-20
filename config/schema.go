package config

import _ "embed"

// StreamSchema is the JSON Schema (draft 2020-12) of stream.yaml: every key
// the file takes, with the values of the enumerated ones. Editors use it
// to complete and check the file; `stream serve` serves it at
// GET /api/schema/stream.yaml. TestStreamSchema keeps it equal to the keys
// the parser accepts.
//
//go:embed schema/stream.schema.json
var StreamSchema []byte

// SettingsSchema is the JSON Schema of Overrides as the settings API
// takes them: the body of PUT /api/pipelines/{p}/settings and of a run
// with its own settings. `stream serve` serves it at GET
// /api/schema/settings. TestSettingsSchema keeps it equal to the JSON
// fields of Overrides.
//
//go:embed schema/settings.schema.json
var SettingsSchema []byte
