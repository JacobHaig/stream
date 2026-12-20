package config

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/notify"
)

// schemaNode is the part of a JSON Schema the tests read.
type schemaNode struct {
	Ref                  string                 `json:"$ref"`
	Enum                 []any                  `json:"enum"`
	Properties           map[string]*schemaNode `json:"properties"`
	AdditionalProperties json.RawMessage        `json:"additionalProperties"`
	Items                *schemaNode            `json:"items"`
	OneOf                []*schemaNode          `json:"oneOf"`
	Defs                 map[string]*schemaNode `json:"$defs"`
}

func readSchema(t *testing.T, data []byte) *schemaNode {
	t.Helper()
	var root schemaNode
	if err := json.Unmarshal(data, &root); err != nil {
		t.Fatalf("the schema is not JSON: %v", err)
	}
	return &root
}

// resolve follows a $ref inside the same schema.
func (root *schemaNode) resolve(t *testing.T, node *schemaNode) *schemaNode {
	t.Helper()
	for node != nil && node.Ref != "" {
		name, found := strings.CutPrefix(node.Ref, "#/$defs/")
		if !found || root.Defs[name] == nil {
			t.Fatalf("unknown $ref %q", node.Ref)
		}
		node = root.Defs[name]
	}
	return node
}

// objectOf returns the object form of a node: the node itself, or its
// oneOf branch that has properties.
func (root *schemaNode) objectOf(t *testing.T, node *schemaNode) *schemaNode {
	t.Helper()
	node = root.resolve(t, node)
	if node.Properties != nil {
		return node
	}
	for _, branch := range node.OneOf {
		if branch = root.resolve(t, branch); branch.Properties != nil {
			return branch
		}
	}
	t.Fatalf("no object in %+v", node)
	return nil
}

// keysOf checks that an object of the schema has exactly the keys want,
// and refuses keys it does not name.
func (root *schemaNode) keysOf(t *testing.T, where string, node *schemaNode, want []string) {
	t.Helper()
	object := root.objectOf(t, node)
	got := slices.Sorted(maps.Keys(object.Properties))
	if !slices.Equal(got, slices.Sorted(slices.Values(want))) {
		t.Errorf("%s: the schema has keys %v, the parser takes %v; update config/schema", where, got, slices.Sorted(slices.Values(want)))
	}
	if string(object.AdditionalProperties) != "false" {
		t.Errorf("%s: the schema must refuse other keys (additionalProperties: false), as the parser does", where)
	}
}

// enumOf checks the values of an enumerated field.
func (root *schemaNode) enumOf(t *testing.T, where string, node *schemaNode, want []string) {
	t.Helper()
	node = root.resolve(t, node)
	var got []string
	for _, value := range node.Enum {
		got = append(got, value.(string))
	}
	if !slices.Equal(slices.Sorted(slices.Values(got)), slices.Sorted(slices.Values(want))) {
		t.Errorf("%s: the schema allows %v, the parser %v", where, got, want)
	}
}

// TestStreamSchema checks the JSON Schema of stream.yaml against the keys
// and values the parser takes.
func TestStreamSchema(t *testing.T) {
	root := readSchema(t, StreamSchema)
	defs := root.Defs
	root.keysOf(t, "the config", root, configKeys)
	for where, want := range map[string][]string{
		"s3": s3Keys, "server": serverKeys, "history": historyKeys, "log": logKeys, "freshnessService": freshnessServiceKeys,
		"secrets": secretsKeys, "computePool": poolKeys, "settings": settingKeys, "pipeline": pipelineKeys,
		"parameter": parameterKeys, "trigger": triggerKeys, "ingestion": ingestionKeys, "expectations": expectationKeys,
		"lineage": lineageKeys, "budget": budgetKeys, "limit": limitKeys, "freshness": freshnessKeys,
		"retries": retriesKeys, "notifications": notificationsKeys, "notifyTarget": notifyTargetKeys,
		"notifyRule": notifyRuleKeys, "maintenanceWindow": maintenanceKeys, "target": targetKeys, "token": tokenKeys,
	} {
		if defs[where] == nil {
			t.Errorf("the schema has no $defs/%s", where)
			continue
		}
		root.keysOf(t, where, defs[where], want)
	}
	// A setting means the same in the defaults and in a pipeline.
	for _, key := range settingKeys {
		if !reflect.DeepEqual(defs["settings"].Properties[key], defs["pipeline"].Properties[key]) {
			t.Errorf("%s differs between the defaults and a pipeline", key)
		}
	}
	root.keysOf(t, "compute pools", root.Properties["compute"].additional(t), poolKeys)
	root.keysOf(t, "pipelines", root.Properties["pipelines"].Items, pipelineKeys)
	root.keysOf(t, "maintenance", root.Properties["maintenance"].Items, maintenanceKeys)
	root.enumOf(t, "retries.on", defs["failureKind"], FailureKinds)
	root.enumOf(t, "notification events", defs["notifyEvent"], notify.Events)
	root.enumOf(t, "notification formats", defs["notifyTarget"].Properties["format"], notify.Formats)
	root.enumOf(t, "parameter types", defs["parameterType"], ParameterTypes)
	root.enumOf(t, "saved_settings", defs["savedSettings"], SavedSettingsPolicies)
	root.keysOf(t, "targets", root.Properties["targets"].additional(t), targetKeys)
	root.enumOf(t, "token roles", defs["role"], RoleNames)
	root.enumOf(t, "refresh_policy", defs["refreshPolicy"], RefreshPolicies)
	root.enumOf(t, "schema_evolution", defs["schemaEvolution"], EvolutionModes)
	root.enumOf(t, "on_violation", defs["expectations"].Properties["on_violation"], ViolationActions)
	root.enumOf(t, "ingestion.mode", defs["ingestion"].Properties["mode"], IngestionModes)
	root.enumOf(t, "ingestion.skip_mode", defs["ingestion"].Properties["skip_mode"], SkipModes)
	root.enumOf(t, "ingestion.schema_policy", defs["ingestion"].Properties["schema_policy"], SchemaPolicies)
	limit := root.objectOf(t, defs["limit"])
	root.enumOf(t, "budget window", limit.Properties["window"], windowNames())
	root.enumOf(t, "budget action", limit.Properties["action"], actionNames())
}

// additional returns the schema of a map's values.
func (node *schemaNode) additional(t *testing.T) *schemaNode {
	t.Helper()
	var out schemaNode
	if err := json.Unmarshal(node.AdditionalProperties, &out); err != nil {
		t.Fatal(err)
	}
	return &out
}

// TestSettingsSchema checks the JSON Schema of the settings body against
// the JSON fields of Overrides.
func TestSettingsSchema(t *testing.T) {
	root := readSchema(t, SettingsSchema)
	root.keysOf(t, "the settings", root, jsonFields(reflect.TypeFor[Overrides]()))
	root.keysOf(t, "trigger", root.Properties["trigger"], jsonFields(reflect.TypeFor[TriggerSpec]()))
	root.keysOf(t, "ingestion", root.Properties["ingestion"], jsonFields(reflect.TypeFor[IngestionOverrides]()))
	if got := slices.Sorted(slices.Values(OverridableFields)); !slices.Equal(got, jsonFields(reflect.TypeFor[Overrides]())) {
		t.Errorf("OverridableFields %v are not the fields of Overrides", got)
	}
	root.keysOf(t, "retries", root.Properties["retries"], jsonFields(reflect.TypeFor[RetrySpec]()))
	root.enumOf(t, "retries.on", root.Properties["retries"].Properties["on"].Items, FailureKinds)
	root.enumOf(t, "refresh_policy", root.Properties["refresh_policy"], RefreshPolicies)
	root.enumOf(t, "schema_evolution", root.Properties["schema_evolution"], EvolutionModes)
	root.enumOf(t, "on_violation", root.Properties["on_violation"], ViolationActions)
	ingestion := root.Properties["ingestion"]
	root.enumOf(t, "ingestion.mode", ingestion.Properties["mode"], IngestionModes)
	root.enumOf(t, "ingestion.skip_mode", ingestion.Properties["skip_mode"], SkipModes)
	root.enumOf(t, "ingestion.schema_policy", ingestion.Properties["schema_policy"], SchemaPolicies)
	root.enumOf(t, "trigger.kind", root.Properties["trigger"].Properties["kind"],
		[]string{string(TriggerEvery), string(TriggerOnArrival), string(TriggerCron), string(TriggerContinuous), string(TriggerManual)})
}

// jsonFields returns the JSON names of a struct's fields, sorted.
func jsonFields(kind reflect.Type) []string {
	var names []string
	for field := range kind.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name != "" && name != "-" {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}
