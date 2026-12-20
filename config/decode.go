package config

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/uhstray-io/stream/budget"
	"github.com/uhstray-io/stream/freshness"
	"github.com/uhstray-io/stream/internal/nodemem"
	"github.com/uhstray-io/stream/plan"
)

// Parse parses and validates a config file's contents. It does not touch
// the file system: paths stay as written, Dir and Name stay empty when the
// file does not set them, and Pipelines is empty when the file has no
// pipelines key. Resolve does the rest; Load is Parse plus Resolve. Parse
// applies a target only when WithTarget names one; it does not read
// STREAM_TARGET.
//
// Errors carry line:col positions; several errors are joined.
func Parse(data []byte, options ...Option) (*Config, error) {
	return parse(data, "", os.LookupEnv, optionsOf(options).targetName(os.LookupEnv, false))
}

func parse(data []byte, file string, lookup func(string) (string, bool), target string) (*Config, error) {
	root, err := parseYAML(data)
	if err != nil {
		var e *Error
		if errors.As(err, &e) {
			e.File = file
		}
		return nil, err
	}
	d := &decoder{file: file, lookup: lookup}
	c := defaults()
	c.discover = true
	if root != nil {
		merged, chosen := d.targets(root, c, target)
		d.config(merged, c, chosen)
		d.otherTargets(root, c.Targets, target)
	} else if target != "" {
		d.errorf(nil, "target %q: the file is empty, so it has no targets; unset %s and --target", target, TargetEnv)
	}
	if c.Storage == "" {
		c.Storage = DefaultStorage
	}
	if c.Checkpoints == "" {
		c.Checkpoints = joinLocation(c.Storage, CheckpointsDir)
	}
	if c.Server.AuthToken == "" {
		if v, ok := lookup(AuthTokenEnv); ok {
			c.Server.AuthToken = Secret(v)
		}
	}
	d.checkServer(c)
	if len(d.errs) > 0 {
		// In file order: defaults is decoded first, wherever it is. The
		// other targets are checked for unknown keys too, and an unknown
		// key of the file is found once per target: each is kept once.
		slices.SortStableFunc(d.errs, func(a, b error) int {
			ea, eb := a.(*Error), b.(*Error)
			if ea.Line != eb.Line {
				return ea.Line - eb.Line
			}
			return ea.Col - eb.Col
		})
		d.errs = slices.CompactFunc(d.errs, func(left, right error) bool { return *left.(*Error) == *right.(*Error) })
		return nil, errors.Join(d.errs...)
	}
	return c, nil
}

// otherTargets decodes each target but the chosen one for unknown keys
// only: their values may name environment variables that are set only
// where the target runs. `stream validate --target NAME` checks a
// target's values.
func (dec *decoder) otherTargets(root *node, names []string, chosen string) {
	block := root.get("targets")
	if root.kind != mapNode || block == nil || block.kind != mapNode {
		return
	}
	for i, key := range block.keys {
		entry := block.vals[i]
		if key.value == chosen || !slices.Contains(names, key.value) || entry.kind != mapNode {
			continue
		}
		check := &decoder{file: dec.file, keysOnly: true, lookup: func(string) (string, bool) { return "", true }}
		scratch := defaults()
		scratch.discover = true
		check.config(overlayRoot(root, entry), scratch, &chosenTarget{name: key.value, block: entry, pipelines: entry.get("pipelines")})
		dec.errs = append(dec.errs, check.errs...)
	}
}

type decoder struct {
	file   string
	lookup func(string) (string, bool)
	errs   []error
	// addressNode is the node of server.address, for checkServer, which
	// runs after decoding (it needs the auth token too).
	addressNode *node
	// keysOnly keeps only the errors of unknown keys: it checks a target
	// that is not chosen, whose values are not read.
	keysOnly bool
}

func (d *decoder) errorf(n *node, format string, args ...any) {
	if d.keysOnly {
		return
	}
	d.report(n, fmt.Sprintf(format, args...))
}

// report records an error at place, also when only unknown keys are
// checked.
func (dec *decoder) report(place *node, msg string) {
	failure := &Error{File: dec.file, Msg: msg}
	if place != nil {
		failure.Line, failure.Col = place.line, place.col
	}
	dec.errs = append(dec.errs, failure)
}

// mapping calls fn for each key of the mapping n, which must be one of
// known. what names n in messages.
func (d *decoder) mapping(n *node, what string, known []string, fn func(key string, v *node)) {
	if n.null {
		return
	}
	if n.kind != mapNode {
		d.errorf(n, "%s must be a mapping (key: value), not %s", what, n.describe())
		return
	}
	for i, k := range n.keys {
		if !slices.Contains(known, k.value) {
			msg := fmt.Sprintf("unknown key %q in %s", k.value, what)
			if s := suggest(k.value, known); s != "" {
				msg += fmt.Sprintf("; did you mean %q?", s)
			} else {
				msg += fmt.Sprintf(" (known keys: %s)", strings.Join(known, ", "))
			}
			d.report(k, msg)
			continue
		}
		fn(k.value, n.vals[i])
	}
}

// scalar returns the text of a scalar node after ${} expansion. ok is
// false for an empty value or an error.
func (d *decoder) scalar(n *node, what string) (string, bool) {
	if n.null {
		return "", false
	}
	if n.kind != scalarNode {
		d.errorf(n, "%s must be a single value, not %s", what, n.describe())
		return "", false
	}
	v, err := expandEnv(n.value, d.lookup)
	if err != nil {
		d.errorf(n, "%s: %v", what, err)
		return "", false
	}
	return v, true
}

func (d *decoder) str(n *node, what string, dst *string) {
	if v, ok := d.scalar(n, what); ok {
		*dst = v
	}
}

func (d *decoder) boolean(n *node, what string, dst *bool) {
	v, ok := d.scalar(n, what)
	if !ok {
		return
	}
	switch strings.ToLower(v) {
	case "true":
		*dst = true
	case "false":
		*dst = false
	default:
		d.errorf(n, "%s must be true or false, not %q", what, v)
	}
}

func (d *decoder) integer(n *node, what string, min int, dst *int) {
	v, ok := d.scalar(n, what)
	if !ok {
		return
	}
	i, err := strconv.Atoi(v)
	switch {
	case err != nil:
		d.errorf(n, "%s must be a whole number, not %q", what, v)
	case i < min:
		d.errorf(n, "%s must be at least %d, not %d", what, min, i)
	default:
		*dst = i
	}
}

func (d *decoder) duration(n *node, what string, dst *time.Duration) {
	v, ok := d.scalar(n, what)
	if !ok {
		return
	}
	dur, err := parseDuration(v)
	if err != nil {
		d.errorf(n, "%s: %v", what, err)
		return
	}
	*dst = dur
}

// oneOf sets dst to the value of n, which must be one of values. Matching
// ignores case, "_" and "-"; dst gets the spelling in values.
func (d *decoder) oneOf(n *node, what string, values []string, dst *string) {
	v, ok := d.scalar(n, what)
	if !ok {
		return
	}
	for _, s := range values {
		if normKey(s) == normKey(v) {
			*dst = s
			return
		}
	}
	d.errorf(n, "%s must be one of %s, not %q", what, strings.Join(values, ", "), v)
}

// list returns a scalar or a list of scalars as a list.
func (d *decoder) list(n *node, what string) []string {
	if n.kind != seqNode {
		if v, ok := d.scalar(n, what); ok {
			return []string{v}
		}
		return nil
	}
	var out []string
	for i, it := range n.items {
		if v, ok := d.scalar(it, fmt.Sprintf("%s[%d]", what, i)); ok {
			out = append(out, v)
		}
	}
	return out
}

// config decodes the root of the file into c, with the chosen target (or
// nil) over it: the root already holds the target's keys but defaults and
// pipelines, which are put over the file's own as a pipeline's settings
// go over the defaults.
func (d *decoder) config(n *node, c *Config, chosen *chosenTarget) {
	known := configKeys
	// defaults is decoded first: pipelines inherit it wherever it is.
	if n.kind == mapNode {
		if v := n.get("defaults"); v != nil {
			d.settings(v, "defaults", &c.Defaults)
		}
	}
	if chosen != nil && chosen.block.kind == mapNode {
		if v := chosen.block.get("defaults"); v != nil {
			d.settings(v, "targets."+chosen.name+".defaults", &c.Defaults)
		}
	}
	d.mapping(n, "the config", known, func(key string, v *node) {
		switch key {
		case "name":
			d.str(v, key, &c.Name)
		case "storage":
			if d.str(v, key, &c.Storage); c.Storage != "" {
				d.checkLocation(v, key, c.Storage)
			}
		case "checkpoints":
			if d.str(v, key, &c.Checkpoints); c.Checkpoints != "" {
				d.checkLocation(v, key, c.Checkpoints)
			}
		case "memory_limit":
			if text, valid := d.scalar(v, key); valid {
				size, err := nodemem.ParseBytes(text)
				if err != nil {
					d.errorf(v, "%s: %v", key, err)
					return
				}
				c.MemoryLimit = size
			}
		case "s3":
			d.s3(v, &c.S3)
		case "server":
			d.server(v, &c.Server)
		case "history":
			d.mapping(v, "history", historyKeys, func(key string, v *node) {
				switch key {
				case "max_updates":
					d.integer(v, "history.max_updates", 1, &c.History.MaxUpdates)
				case "settings_versions":
					d.integer(v, "history.settings_versions", 1, &c.History.SettingsVersions)
				case "retention":
					d.duration(v, "history.retention", &c.History.Retention)
				}
			})
		case "log":
			d.mapping(v, "log", logKeys, func(key string, v *node) {
				switch key {
				case "level":
					d.oneOf(v, "log.level", []string{"debug", "info", "warn", "error"}, &c.Log.Level)
				case "format":
					d.oneOf(v, "log.format", []string{"text", "json"}, &c.Log.Format)
				}
			})
		case "freshness":
			// webhook is not a key any more; it is taken only to say what
			// replaced it.
			d.mapping(v, "freshness", append(slices.Clone(freshnessServiceKeys), "webhook"), func(key string, value *node) {
				switch key {
				case "check":
					if d.duration(value, "freshness.check", &c.Freshness.Check); c.Freshness.Check <= 0 {
						d.errorf(value, "freshness.check must be more than 0")
					}
				case "webhook":
					d.errorf(value, "freshness.webhook is replaced by notifications: add a target and a rule on freshness_warn, freshness_breach and freshness_recovered")
				}
			})
		case "secrets":
			d.mapping(v, "secrets", secretsKeys, func(key string, value *node) {
				d.str(value, "secrets.file", &c.Secrets.File)
			})
		case "identities":
			d.identities(v, c)
		case "notifications":
			d.notifications(v, &c.Notifications)
		case "compute":
			d.computePools(v, c)
		case "maintenance":
			d.maintenance(v, c)
		case "pipelines":
			c.discover = false
			d.pipelines(v, c)
		case "saved_settings":
			d.oneOf(v, key, SavedSettingsPolicies, &c.SavedSettings)
		case "targets":
			// targets put the chosen one over the file before this.
		}
	})
	d.targetPipelines(chosen, c)
	d.checkPools(n, c, chosen)
	d.checkIdentities(n, c, chosen)
	d.checkMaintenance(n, c)
}

// computePools decodes the compute key: one mapping per pool, by name.
func (dec *decoder) computePools(block *node, cfg *Config) {
	if block.null {
		return
	}
	if block.kind != mapNode {
		dec.errorf(block, "compute must be a mapping of pool names to pools, not %s", block.describe())
		return
	}
	for i, key := range block.keys {
		name := key.value
		if err := CheckPoolName(name); err != nil {
			dec.errorf(key, "compute: %v", err)
			continue
		}
		what := "compute." + name
		pool := &ComputePool{Name: name, Line: key.line}
		dec.mapping(block.vals[i], what, poolKeys, func(field string, value *node) {
			switch field {
			case "description":
				dec.str(value, what+"."+field, &pool.Description)
			case "parallelism":
				dec.integer(value, what+"."+field, 0, &pool.Parallelism)
			case "memory_bound":
				if text, present := dec.scalar(value, what+"."+field); present {
					size, err := nodemem.ParseBound(text)
					if err != nil {
						dec.errorf(value, "%s.%s: %v", what, field, err)
						return
					}
					pool.MemoryBound = size
				}
			case "max_concurrent_updates":
				dec.integer(value, what+"."+field, 0, &pool.MaxConcurrentUpdates)
			}
		})
		cfg.Compute = append(cfg.Compute, pool)
	}
}

// checkPools reports a pipeline, or the defaults, that names a compute
// pool the file (with its chosen target) does not define.
func (dec *decoder) checkPools(root *node, cfg *Config, chosen *chosenTarget) {
	check := func(place *node, what, name string) {
		if name != "" && cfg.Pool(name) == nil {
			dec.errorf(place, "%s.compute: unknown compute pool %q (pools: %s)", what, name, strings.Join(poolNames(cfg), ", "))
		}
	}
	// The place of the defaults' pool: the target's when it sets one.
	for _, block := range []*node{targetBlock(chosen), root} {
		if block == nil || block.kind != mapNode {
			continue
		}
		if defaults := block.get("defaults"); defaults != nil && defaults.kind == mapNode {
			if value := defaults.get("compute"); value != nil && !value.null {
				check(value, "defaults", cfg.Defaults.Compute)
				break
			}
		}
	}
	for _, pipeline := range cfg.Pipelines {
		check(&node{line: pipeline.Line, col: 1}, "pipeline "+pipeline.Name, pipeline.Compute)
	}
}

func poolNames(cfg *Config) []string {
	var names []string
	for _, pool := range cfg.Pools() {
		names = append(names, pool.Name)
	}
	return names
}

// CheckPoolName checks the name of a compute pool: letters, digits, "_"
// and "-", starting with a letter.
func CheckPoolName(name string) error {
	if name == "" {
		return errors.New("a compute pool needs a name")
	}
	for i, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
		if !letter && (i == 0 || !(char >= '0' && char <= '9' || char == '_' || char == '-')) {
			return fmt.Errorf("compute pool name %q must start with a letter and hold only letters, digits, _ and -", name)
		}
	}
	return nil
}

// parameters decodes a parameters mapping into settings, adding to or
// replacing the values and types it already holds. A parameter is written
// in the short form, name: value, or in the long form, name: {type: int,
// default: 10}. The short form keeps the type declared for the name
// before (in the defaults), and is a string when there is none.
func (dec *decoder) parameters(block *node, what string, settings *Settings) {
	if block.null {
		return
	}
	if block.kind != mapNode {
		dec.errorf(block, "%s must be a mapping (name: value, or name: {type: int, default: 10}), not %s", what, block.describe())
		return
	}
	values := maps.Clone(settings.Parameters)
	if values == nil {
		values = map[string]string{}
	}
	types := maps.Clone(settings.ParameterTypes)
	if types == nil {
		types = map[string]ParameterType{}
	}
	for i, key := range block.keys {
		name, value := key.value, block.vals[i]
		field := what + "." + name
		if err := CheckParameterName(name); err != nil {
			dec.errorf(key, "%s: %v", what, err)
			continue
		}
		kind := types[name]
		text, hasValue := "", true
		valueNode, valueField := value, field
		switch {
		case value.kind == mapNode:
			hasValue = false
			dec.mapping(value, field, parameterKeys, func(entry string, given *node) {
				switch entry {
				case "type":
					if typeText, present := dec.scalar(given, field+".type"); present {
						parsed, err := ParseParameterType(typeText)
						if err != nil {
							dec.errorf(given, "%s.type: %v", field, err)
							return
						}
						kind = parsed
					}
				case "default":
					valueNode, valueField = given, field+".default"
					if !given.null {
						text, hasValue = dec.scalar(given, field+".default")
					}
				}
			})
			if value.get("type") == nil {
				dec.errorf(value, "%s needs a type (types: %s)", field, strings.Join(ParameterTypes, ", "))
				continue
			}
			types[name] = kind
		case !value.null:
			var present bool
			if text, present = dec.scalar(value, field); !present {
				continue
			}
		}
		if !hasValue {
			// A declared parameter with no default: the saved settings or
			// the run give its value. A default inherited from the
			// defaults stays.
			continue
		}
		if _, err := kind.Check(text); err != nil {
			dec.errorf(valueNode, "%s: %v", valueField, err)
			continue
		}
		values[name] = text
	}
	settings.Parameters, settings.ParameterTypes = values, types
}

// freshnessBlock decodes a pipeline's (or the defaults') freshness block.
// The keys are the same as the freshness.* table properties, without the
// prefix, so a bound written in stream.yaml and one written in SQL say the
// same thing.
func (dec *decoder) freshnessBlock(block *node, what string, declaration *freshness.Declaration) {
	known := freshnessKeys
	out := *declaration
	before := len(dec.errs)
	dec.mapping(block, what, known, func(key string, value *node) {
		field := what + "." + key
		switch key {
		case "measure":
			var text string
			if dec.str(value, field, &text); text != "" {
				out.Measure = freshness.Measure(strings.ToLower(text))
			}
		case "event_column":
			dec.str(value, field, &out.EventColumn)
		case "mode":
			var text string
			if dec.str(value, field, &text); text != "" {
				out.Mode = freshness.Mode(strings.ToLower(text))
			}
		case "unachievable":
			dec.oneOf(value, field, []string{freshness.FailUnachievable, freshness.WarnUnachievable}, &out.Unachievable)
		case "warn_after":
			dec.duration(value, field, &out.WarnAfter)
		case "error_after":
			dec.duration(value, field, &out.ErrorAfter)
		case "every":
			dec.duration(value, field, &out.Every)
		}
	})
	if len(dec.errs) > before {
		return
	}
	if err := out.Validate(); err != nil {
		for _, one := range splitJoined(err) {
			dec.errorf(block, "%s: %s", what, one)
		}
		return
	}
	*declaration = out
}

// splitJoined returns the messages of an errors.Join tree.
func splitJoined(err error) []string {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var out []string
		for _, one := range joined.Unwrap() {
			out = append(out, splitJoined(one)...)
		}
		return out
	}
	return []string{err.Error()}
}

// s3 decodes the S3 settings. Secrets must come from the environment
// (${VAR}), so that they are never written in the file; the access key ID
// and the secret are given together or not at all.
func (d *decoder) s3(n *node, s *S3) {
	known := s3Keys
	nodes := map[string]*node{}
	d.mapping(n, "s3", known, func(key string, v *node) {
		what := "s3." + key
		nodes[key] = v
		secret := func(dst *Secret) {
			if v.kind == scalarNode && !v.null && !strings.Contains(v.value, "${") {
				d.errorf(v, "%s is written in the file; write it as ${VAR} and set VAR in the environment", what)
				return
			}
			var x string
			d.str(v, what, &x)
			*dst = Secret(x)
		}
		switch key {
		case "endpoint":
			if d.str(v, what, &s.Endpoint); s.Endpoint != "" {
				if u, err := url.Parse(s.Endpoint); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" ||
					(u.Path != "" && u.Path != "/") || u.RawQuery != "" {
					d.errorf(v, "%s %q must be http://host[:port] or https://host[:port], with no path", what, s.Endpoint)
				}
			}
		case "region":
			d.str(v, what, &s.Region)
		case "path_style":
			d.boolean(v, what, &s.PathStyle)
		case "access_key_id":
			d.str(v, what, &s.AccessKeyID)
		case "secret_access_key":
			secret(&s.SecretAccessKey)
		case "session_token":
			secret(&s.SessionToken)
		}
	})
	switch {
	case s.AccessKeyID != "" && s.SecretAccessKey == "" && nodes["access_key_id"] != nil:
		d.errorf(nodes["access_key_id"], "s3.access_key_id is set but s3.secret_access_key is not; give both, or neither to use AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	case s.SecretAccessKey != "" && s.AccessKeyID == "" && nodes["secret_access_key"] != nil:
		d.errorf(nodes["secret_access_key"], "s3.secret_access_key is set but s3.access_key_id is not; give both, or neither to use AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY")
	}
}

func (d *decoder) server(n *node, s *Server) {
	known := serverKeys
	d.mapping(n, "server", known, func(key string, v *node) {
		what := "server." + key
		switch key {
		case "address":
			d.str(v, what, &s.Address)
			d.addressNode = v
		case "dashboard":
			d.boolean(v, what, &s.Dashboard)
		case "metrics":
			d.boolean(v, what, &s.Metrics)
		case "auth_token":
			var x string
			d.str(v, what, &x)
			if placeholder(x) {
				d.errorf(v, "%s is %q, which is a placeholder, not a token (a printed config shows secrets that way); "+
					"write the token, or better, write auth_token: ${%s} and set %s in the environment",
					what, x, AuthTokenEnv, AuthTokenEnv)
				return
			}
			s.AuthToken = Secret(x)
		case "tokens":
			d.tokens(v, s)
		case "allow_unauthenticated":
			d.boolean(v, what, &s.AllowUnauthenticated)
		case "shutdown_grace":
			d.duration(v, what, &s.ShutdownGrace)
		}
	})
}

// tokens decodes server.tokens: a mapping of names to bearer tokens. A
// token is a value (the short form, with the role DefaultRole) or a
// mapping with token, role and pipelines.
func (dec *decoder) tokens(block *node, server *Server) {
	if block.null {
		return
	}
	if block.kind != mapNode {
		dec.errorf(block, "server.tokens must be a mapping of names to tokens, such as alice: ${ALICE_TOKEN} or alice: {token: ${ALICE_TOKEN}, role: editor}, not %s", block.describe())
		return
	}
	for i, key := range block.keys {
		name := key.value
		what := "server.tokens." + name
		if err := CheckTokenName(name); err != nil {
			dec.errorf(key, "%s: %v", what, err)
			continue
		}
		named := NamedToken{Name: name, Role: DefaultRole}
		given, tokenWhat := block.vals[i], what
		if given.kind == mapNode {
			given, tokenWhat = nil, what+".token"
			before := len(dec.errs)
			dec.mapping(block.vals[i], what, tokenKeys, func(entry string, value *node) {
				switch entry {
				case "token":
					given = value
				case "role":
					var text string
					dec.str(value, what+".role", &text)
					role, err := ParseRole(text)
					if err != nil {
						dec.errorf(value, "%s.role: %v", what, err)
						return
					}
					named.Role = role
				case "pipelines":
					named.Pipelines = dec.list(value, what+".pipelines")
					if len(named.Pipelines) == 0 {
						dec.errorf(value, "%s.pipelines is empty; leave it out to give the role on every pipeline", what)
					}
				}
			})
			if len(dec.errs) > before {
				continue
			}
			if given == nil {
				dec.errorf(block.vals[i], "%s has no token; give it, such as token: ${%s_TOKEN}", what, envName(name))
				continue
			}
		}
		var value string
		dec.str(given, tokenWhat, &value)
		if value == "" {
			dec.errorf(given, "%s is empty; give the token, such as %s: ${%s_TOKEN}", tokenWhat, name, envName(name))
			continue
		}
		if placeholder(value) {
			dec.errorf(given, "%s is %q, which is a placeholder, not a token (a printed config shows secrets that way); write ${VARIABLE} and set the variable", tokenWhat, value)
			continue
		}
		named.Token = Secret(value)
		if err := named.checkAccess(); err != nil {
			dec.errorf(block.vals[i], "%v", err)
			continue
		}
		server.Tokens = append(server.Tokens, named)
	}
}

// envName is a token name as an environment variable would spell it.
func envName(name string) string {
	return strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(name))
}

// CheckTokenName checks the name of a token: it starts with a letter and
// holds letters, digits, _, - and . (an email-like name such as
// ops.alice works).
func CheckTokenName(name string) error {
	if name == "" {
		return errors.New("a token needs a name")
	}
	for i, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
		if !letter && (i == 0 || !(char >= '0' && char <= '9' || char == '_' || char == '-' || char == '.')) {
			return fmt.Errorf("token name %q must start with a letter and hold only letters, digits, _, - and .", name)
		}
	}
	if len(name) > 64 {
		return fmt.Errorf("token name %q is longer than 64 characters", name)
	}
	return nil
}

// CheckTokens checks the bearer tokens of a server: every name once,
// every token once (two names with one token could not be told apart),
// auth_token's name, DefaultTokenName, not used again, and every role
// and pipeline scope valid.
func CheckTokens(server Server) error {
	names := map[string]bool{}
	tokens := map[Secret]string{}
	if server.AuthToken != "" {
		names[DefaultTokenName] = true
		tokens[server.AuthToken] = DefaultTokenName
	}
	for _, named := range server.Tokens {
		if err := CheckTokenName(named.Name); err != nil {
			return err
		}
		if named.Token == "" {
			return fmt.Errorf("server.tokens.%s is empty", named.Name)
		}
		if err := named.checkAccess(); err != nil {
			return err
		}
		if names[named.Name] {
			if named.Name == DefaultTokenName {
				return fmt.Errorf("server.tokens.%s: the name %q is auth_token's (and %s's); give this token another name", named.Name, DefaultTokenName, AuthTokenEnv)
			}
			return fmt.Errorf("server.tokens.%s is given twice", named.Name)
		}
		if other, taken := tokens[named.Token]; taken {
			return fmt.Errorf("server.tokens.%s has the same token as %s; give each name its own token, so that the events can tell them apart", named.Name, other)
		}
		names[named.Name], tokens[named.Token] = true, named.Name
	}
	return nil
}

// placeholder reports whether a secret is a placeholder that was copied
// instead of the real value: "<redacted>" (what YAML writes), any "<...>",
// "redacted" or "[redacted]" in any case, or only asterisks.
func placeholder(s string) bool {
	s = strings.TrimSpace(s)
	switch {
	case len(s) >= 2 && s[0] == '<' && s[len(s)-1] == '>':
		return true
	case strings.EqualFold(s, "redacted"), strings.EqualFold(s, "[redacted]"):
		return true
	case s != "" && strings.Trim(s, "*") == "":
		return true
	}
	return false
}

// checkServer checks the listen address (see CheckServer).
func (d *decoder) checkServer(c *Config) {
	if err := CheckServer(c.Server); err != nil {
		d.errorf(d.addressNode, "%v", err)
	}
}

// CheckServer checks a listen address and its auth settings: the address
// is host:port, and a non-loopback address needs an auth token, or
// AllowUnauthenticated, because the API can pause, refresh and cancel
// pipelines. Programs that change Address after Load (such as a --addr
// flag) call it again.
func CheckServer(s Server) error {
	host, port, err := net.SplitHostPort(s.Address)
	if err != nil {
		return fmt.Errorf("server.address %q must be host:port, such as %s", s.Address, DefaultAddress)
	}
	if p, err := strconv.Atoi(port); err != nil || p < 0 || p > 65535 {
		return fmt.Errorf("server.address %q has a bad port %q", s.Address, port)
	}
	if err := CheckTokens(s); err != nil {
		return err
	}
	if !IsLoopback(host) && s.AuthToken == "" && len(s.Tokens) == 0 && !s.AllowUnauthenticated {
		return fmt.Errorf("server.address %q can be reached from other machines, and the API can pause, refresh and cancel pipelines, "+
			"so it needs an auth token. Fix it in one of these ways: "+
			"(1) set the %s environment variable to a secret token, or add auth_token: ${MY_TOKEN} under server; "+
			"(2) listen on this machine only with address: 127.0.0.1:%s; "+
			"(3) if anyone who can reach the port may control the pipelines, add allow_unauthenticated: true under server",
			s.Address, AuthTokenEnv, port)
	}
	return nil
}

// IsLoopback reports whether a listen host only listens on this machine:
// localhost or a loopback IP. An empty host listens everywhere.
func IsLoopback(host string) bool {
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// settings decodes pipeline settings (the defaults key, or the keys of one
// pipeline) into s, which already holds the inherited values.
func (d *decoder) settings(n *node, what string, s *Settings) {
	d.mapping(n, what, settingKeys, func(key string, v *node) { d.setting(key, v, what, s) })
}

// The keys of each mapping of stream.yaml. TestStreamSchema checks the
// JSON Schema of the file (StreamSchema) against them.
var (
	configKeys = []string{"name", "storage", "checkpoints", "memory_limit", "s3", "server", "history", "log",
		"freshness", "secrets", "identities", "notifications", "compute", "maintenance", "saved_settings", "defaults", "pipelines", "targets"}
	s3Keys               = []string{"endpoint", "region", "path_style", "access_key_id", "secret_access_key", "session_token"}
	serverKeys           = []string{"address", "dashboard", "metrics", "auth_token", "tokens", "allow_unauthenticated", "shutdown_grace"}
	tokenKeys            = []string{"token", "role", "pipelines"}
	historyKeys          = []string{"max_updates", "retention", "settings_versions"}
	logKeys              = []string{"level", "format"}
	freshnessServiceKeys = []string{"check"}
	secretsKeys          = []string{"file"}
	identityKeys         = []string{"description", "secrets", "storage"}
	notificationsKeys    = []string{"targets", "rules"}
	notifyTargetKeys     = []string{"url", "url_file", "secret", "secret_file", "format", "timeout", "retries"}
	notifyRuleKeys       = []string{"on", "targets", "pipelines"}
	maintenanceKeys      = []string{"pool", "pipeline", "cron", "timezone", "duration", "reason"}
	retriesKeys          = []string{"count", "backoff", "max_backoff", "on"}
	poolKeys             = []string{"description", "parallelism", "memory_bound", "max_concurrent_updates"}
	pipelineKeys         = append([]string{"name", "sql"}, settingKeys...)
	parameterKeys        = []string{"type", "default"}
	triggerKeys          = []string{"every", "on_arrival", "settle", "cron", "timezone", "continuous", "manual"}
	ingestionKeys        = []string{"mode", "skip_mode", "chunk_retries", "schema_policy", "memory_bound"}
	expectationKeys      = []string{"on_violation"}
	lineageKeys          = []string{"capture"}
	freshnessKeys        = []string{"measure", "warn_after", "error_after", "event_column", "mode", "every", "unachievable"}
)

var settingKeys = []string{"compute", "parameters", "trigger", "parallelism", "refresh_policy", "schema_evolution", "ingestion", "expectations", "budget", "freshness", "lineage", "timeout", "retries", "priority", "run_as"}

func (d *decoder) setting(key string, v *node, what string, s *Settings) {
	what += "." + key
	switch key {
	case "compute":
		if d.str(v, what, &s.Compute); s.Compute != "" {
			if err := CheckPoolName(s.Compute); err != nil {
				d.errorf(v, "%s: %v", what, err)
			}
		}
	case "parameters":
		d.parameters(v, what, s)
	case "trigger":
		d.trigger(v, what, &s.Trigger)
	case "parallelism":
		d.integer(v, what, 0, &s.Parallelism)
	case "refresh_policy":
		d.oneOf(v, what, []string{string(plan.RefreshRecompute), string(plan.RefreshNewDataOnly)}, (*string)(&s.RefreshPolicy))
	case "schema_evolution":
		d.oneOf(v, what, []string{EvolutionAddNewColumns, EvolutionRescue, EvolutionFailOnNewColumns, EvolutionNone}, &s.SchemaEvolution)
	case "ingestion":
		d.ingestion(v, what, &s.Ingestion)
	case "expectations":
		d.mapping(v, what, expectationKeys, func(key string, v *node) {
			d.oneOf(v, what+"."+key, []string{ViolationWarn, ViolationDrop, ViolationFail}, &s.Expectations.OnViolation)
		})
	case "budget":
		d.budget(v, what, &s.Budget)
	case "freshness":
		d.freshnessBlock(v, what, &s.Freshness)
	case "lineage":
		d.mapping(v, what, lineageKeys, func(key string, value *node) {
			if value.null {
				return // an empty value sets nothing, as everywhere in the file
			}
			d.boolean(value, what+"."+key, &s.Lineage.Capture)
			s.Lineage.Set = true
		})
	case "timeout":
		if text, present := d.scalar(v, what); present {
			timeout, err := ParseTimeout(text)
			if err != nil {
				d.errorf(v, "%s: %v", what, err)
				return
			}
			s.Timeout = timeout
		}
	case "retries":
		s.Retries = Retries{}
		d.retries(v, what, &s.Retries)
	case "priority":
		d.integer(v, what, math.MinInt32, &s.Priority)
	case "run_as":
		if d.str(v, what, &s.RunAs); s.RunAs != "" {
			if err := CheckIdentityName(s.RunAs); err != nil {
				d.errorf(v, "%s: %v", what, err)
			}
		}
	}
}

func (dec *decoder) ingestion(block *node, what string, out *Ingestion) {
	keys := ingestionKeys
	dec.mapping(block, what, keys, func(key string, value *node) {
		if value.null {
			return
		}
		field := what + "." + key
		switch key {
		case "mode":
			dec.oneOf(value, field, []string{"strict", "permissive"}, &out.Mode)
		case "skip_mode":
			dec.oneOf(value, field, []string{"record", "segment", "file"}, &out.SkipMode)
		case "chunk_retries":
			out.ChunkRetries = new(int)
			dec.integer(value, field, 0, out.ChunkRetries)
		case "schema_policy":
			dec.oneOf(value, field, []string{"evolve", "growOnce", "locked"}, &out.SchemaPolicy)
		case "memory_bound":
			if text, present := dec.scalar(value, field); present {
				size, err := nodemem.ParseBound(text)
				if err != nil {
					dec.errorf(value, "%s: %v", field, err)
					return
				}
				out.MemoryBound = size
			}
		}
	})
}

// budgetKeys are the dimensions a budget may limit, as written in the file.
var budgetKeys = func() []string {
	out := make([]string, 0, len(budget.Dimensions))
	for _, dimension := range budget.Dimensions {
		out = append(out, string(dimension))
	}
	return out
}()

// limitKeys are the keys of one limit.
var limitKeys = []string{"limit", "window", "action", "warn_at", "auto_resume"}

// budget decodes a budget mapping: one entry per dimension, each either a
// bare limit (`cpu: 10m`) or a mapping with limit, window, action, warn_at
// and auto_resume.
//
// A pipeline's own entry replaces the default for that dimension whole,
// rather than merging field by field. A half-inherited limit — this
// pipeline's number with the project's action — is the kind of thing
// nobody means and everybody has to go and look up.
func (dec *decoder) budget(block *node, what string, declared *budget.Budget) {
	dec.mapping(block, what, budgetKeys, func(key string, entry *node) {
		dimension := budget.Dimension(key)
		limit, found := dec.limit(entry, what+"."+key, dimension)
		if !found {
			return
		}
		if err := limit.Validate(); err != nil {
			for _, line := range strings.Split(err.Error(), "\n") {
				dec.errorf(entry, "%s", strings.Replace(line, "budget."+key, what+"."+key, 1))
			}
			return
		}
		declared.Set(limit)
	})
}

// limit decodes one dimension's entry.
func (dec *decoder) limit(entry *node, what string, dimension budget.Dimension) (budget.Limit, bool) {
	limit := budget.Limit{Dimension: dimension, Window: dimension.DefaultWindow(),
		Action: budget.DefaultAction, WarnRatio: budget.DefaultWarnRatio}
	if entry.null {
		dec.errorf(entry, "%s needs a limit, such as { limit: 10m, action: pause }", what)
		return limit, false
	}
	if entry.kind == scalarNode {
		return limit, dec.limitValue(entry, what, &limit)
	}
	seen := false
	dec.mapping(entry, what, limitKeys, func(key string, given *node) {
		field := what + "." + key
		switch key {
		case "limit":
			seen = dec.limitValue(given, field, &limit)
		case "window":
			var window string
			dec.oneOf(given, field, windowNames(), &window)
			if window != "" {
				limit.Window = budget.Window(window)
			}
		case "action":
			var action string
			dec.oneOf(given, field, actionNames(), &action)
			if action != "" {
				limit.Action = budget.Action(action)
			}
		case "warn_at":
			if text, found := dec.scalar(given, field); found {
				ratio, err := budget.ParseRatio(text)
				if err != nil {
					dec.errorf(given, "%s: %v", field, err)
					return
				}
				limit.WarnRatio = ratio
			}
		case "auto_resume":
			dec.boolean(given, field, &limit.AutoResume)
		}
	})
	if !seen && len(dec.errs) == 0 {
		dec.errorf(entry, "%s needs a limit, such as { limit: 10m, action: pause }", what)
	}
	return limit, seen
}

// limitValue reads the number of a limit in its dimension's unit.
func (dec *decoder) limitValue(given *node, what string, limit *budget.Limit) bool {
	text, found := dec.scalar(given, what)
	if !found {
		dec.errorf(given, "%s needs a limit, such as { limit: 10m, action: pause }", what)
		return false
	}
	value, err := budget.ParseValue(limit.Dimension, text)
	if err != nil {
		dec.errorf(given, "%s: %v", what, err)
		return false
	}
	limit.Value = value
	return true
}

func windowNames() []string {
	out := make([]string, 0, len(budget.Windows))
	for _, window := range budget.Windows {
		out = append(out, string(window))
	}
	return out
}

func actionNames() []string {
	out := make([]string, 0, len(budget.Actions))
	for _, action := range budget.Actions {
		out = append(out, string(action))
	}
	return out
}

// trigger decodes `continuous`, `manual`, `on_arrival`, or a mapping with
// one of every, on_arrival, cron, continuous: true or manual: true (and
// settle with on_arrival, timezone with cron).
func (d *decoder) trigger(n *node, what string, t *Trigger) {
	if n.null {
		return
	}
	if n.kind == scalarNode {
		v, ok := d.scalar(n, what)
		if !ok {
			return
		}
		switch k := TriggerKind(strings.ToLower(v)); k {
		case TriggerContinuous, TriggerManual, TriggerOnArrival:
			*t = Trigger{Kind: k}
		default:
			if _, err := parseDuration(v); err == nil {
				d.errorf(n, "%s %q: write { every: %s }", what, v, v)
			} else {
				d.errorf(n, "%s must be continuous, manual, on_arrival, { every: <duration> }, { on_arrival: <duration> } or { cron: \"<expression>\" }, not %q", what, v)
			}
		}
		return
	}
	before := len(d.errs)
	var out Trigger
	var kinds []string
	var tzNode, settleNode *node
	d.mapping(n, what, triggerKeys, func(key string, v *node) {
		w := what + "." + key
		switch key {
		case "every":
			kinds = append(kinds, key)
			out.Kind = TriggerEvery
			if d.duration(v, w, &out.Every); out.Every < 0 || out.Every == 0 && !v.null && len(d.errs) == before {
				d.errorf(v, "%s must be more than 0", w)
			}
		case "on_arrival":
			kinds = append(kinds, key)
			out.Kind = TriggerOnArrival
			if d.duration(v, w, &out.Every); out.Every < 0 || out.Every == 0 && !v.null && len(d.errs) == before {
				d.errorf(v, "%s must be more than 0", w)
			}
		case "settle":
			settleNode = v
			if d.duration(v, w, &out.Settle); out.Settle < 0 || out.Settle == 0 && !v.null && len(d.errs) == before {
				d.errorf(v, "%s must be more than 0; for no settle window use { every: <duration> }", w)
			}
		case "cron":
			kinds = append(kinds, key)
			out.Kind = TriggerCron
			if d.str(v, w, &out.Cron); out.Cron != "" {
				if err := checkCron(out.Cron); err != nil {
					d.errorf(v, "%s %q: %v", w, out.Cron, err)
				}
			}
		case "timezone":
			tzNode = v
			if d.str(v, w, &out.Timezone); out.Timezone != "" {
				if _, err := time.LoadLocation(out.Timezone); err != nil {
					d.errorf(v, "%s: unknown time zone %q", w, out.Timezone)
				}
			}
		case "continuous", "manual":
			on := false
			d.boolean(v, w, &on)
			if on {
				kinds = append(kinds, key)
				out.Kind = TriggerKind(key)
			}
		}
	})
	switch {
	case len(d.errs) > before:
		return
	case len(kinds) == 0:
		d.errorf(n, "%s needs one of every, on_arrival, cron, continuous: true or manual: true", what)
		return
	case len(kinds) > 1:
		d.errorf(n, "%s has both %s and %s; give only one", what, kinds[0], kinds[1])
		return
	case tzNode != nil && out.Kind != TriggerCron:
		d.errorf(tzNode, "%s.timezone is only used with cron", what)
		return
	case settleNode != nil && out.Kind != TriggerOnArrival:
		d.errorf(settleNode, "%s.settle is only used with on_arrival", what)
		return
	case out.Kind == TriggerEvery && out.Every == 0, out.Kind == TriggerOnArrival && out.Every == 0,
		out.Kind == TriggerCron && out.Cron == "":
		d.errorf(n, "%s.%s needs a value", what, kinds[0])
		return
	}
	*t = out
}

func (d *decoder) pipelines(n *node, c *Config) {
	if n.null {
		d.errorf(n, "pipelines is empty; list at least one pipeline, or remove the key to find pipelines from the folder layout")
		return
	}
	if n.kind != seqNode {
		d.errorf(n, "pipelines must be a list (- name: ...), not %s", n.describe())
		return
	}
	if len(n.items) == 0 {
		d.errorf(n, "pipelines is empty; list at least one pipeline, or remove the key to find pipelines from the folder layout")
	}
	seen := map[string]*Pipeline{}
	for i, it := range n.items {
		what := fmt.Sprintf("pipelines[%d]", i)
		if it.null {
			d.errorf(it, "%s is empty; give it at least sql:", what)
			continue
		}
		before := len(d.errs)
		p := &Pipeline{Line: it.line, Settings: c.Defaults.inherit()}
		var sqlNode *node
		d.mapping(it, what, pipelineKeys, func(key string, v *node) {
			switch key {
			case "name":
				d.str(v, what+".name", &p.Name)
			case "sql":
				sqlNode = v
				p.SQL = d.list(v, what+".sql")
			default:
				d.setting(key, v, what, &p.Settings)
			}
		})
		if it.kind != mapNode || len(d.errs) > before {
			continue
		}
		if sqlNode == nil || len(p.SQL) == 0 {
			d.errorf(it, "%s needs sql: a folder of .sql files, a .sql file, or a list of them", what)
			continue
		}
		if p.Name == "" && len(p.SQL) > 0 {
			p.Name = defaultName(p.SQL[0])
		}
		if err := checkName(p.Name); err != nil {
			d.errorf(it, "%s: %v", what, err)
			continue
		}
		if prev, ok := seen[p.Name]; ok {
			d.errorf(it, "%s: two pipelines are named %q (the other is at line %d)", what, p.Name, prev.Line)
			continue
		}
		seen[p.Name] = p
		c.Pipelines = append(c.Pipelines, p)
	}
}

// defaultName names a pipeline after its first sql entry.
func defaultName(entry string) string {
	entry = strings.TrimRight(strings.ReplaceAll(entry, "\\", "/"), "/")
	if i := strings.LastIndexByte(entry, '/'); i >= 0 {
		entry = entry[i+1:]
	}
	if len(entry) > 4 && strings.EqualFold(entry[len(entry)-4:], ".sql") {
		entry = entry[:len(entry)-4]
	}
	return entry
}

// checkName checks a pipeline name, which becomes a folder under the
// checkpoints.
func checkName(name string) error {
	switch {
	case name == "":
		return errors.New("the pipeline has no name")
	case name == "." || name == "..":
		return fmt.Errorf("%q is not a valid pipeline name", name)
	case name == SettingsDir:
		return fmt.Errorf("%q is reserved: saved settings are kept under <checkpoints>/%s", name, SettingsDir)
	case strings.ContainsAny(name, "/\\"):
		return fmt.Errorf("pipeline name %q cannot contain / or \\", name)
	}
	for _, r := range name {
		if r < ' ' || r == 0x7f {
			return fmt.Errorf("pipeline name %q has a control character", name)
		}
	}
	return nil
}

// checkLocation checks a storage or checkpoints location.
func (d *decoder) checkLocation(n *node, what, loc string) {
	if !isURL(loc) {
		return
	}
	u, err := url.Parse(loc)
	if err != nil {
		d.errorf(n, "%s %q is not a valid URL: %v", what, loc, err)
		return
	}
	switch strings.ToLower(u.Scheme) {
	case "file", "mem":
	case "s3":
		switch {
		case u.Host == "":
			d.errorf(n, "%s %q has no bucket; use s3://bucket/prefix", what, loc)
		case u.User != nil:
			d.errorf(n, "%s: credentials in URLs are not supported; use s3.access_key_id and s3.secret_access_key, or AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY", what)
		}
	default:
		d.errorf(n, "%s %q: unsupported URL scheme %q (use a local path, file://, or s3://)", what, loc, u.Scheme)
	}
}

// joinLocation joins a storage path or URL with a name. A URL's query
// stays at the end, and a bare local path gets '/' separators throughout,
// both as in stream.TableLocation. This package keeps its own copy of that
// rule because it depends on nothing but the standard library; the two must
// return the same location for the same input.
func joinLocation(base, name string) string {
	if isURL(base) {
		path, query, hasQuery := strings.Cut(base, "?")
		path = strings.TrimRight(path, "/") + "/" + name
		if hasQuery {
			path += "?" + query
		}
		return path
	}
	return strings.TrimRight(filepath.ToSlash(base), "/") + "/" + name
}

// expandEnv expands ${VAR} and ${VAR:-default} in s. "$${" writes a
// literal "${". An unset VAR with no default is an error; with a default,
// the default is used when VAR is unset or empty.
func expandEnv(s string, lookup func(string) (string, bool)) (string, error) {
	if !strings.Contains(s, "${") {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		if strings.HasPrefix(s[i:], "$${") {
			b.WriteString("${")
			i += 3
			continue
		}
		if !strings.HasPrefix(s[i:], "${") {
			b.WriteByte(s[i])
			i++
			continue
		}
		end := strings.IndexByte(s[i:], '}')
		if end < 0 {
			return "", fmt.Errorf("%q has no closing }", s[i:])
		}
		expr := s[i+2 : i+end]
		name, def, hasDef := strings.Cut(expr, ":-")
		if !validEnvName(name) {
			return "", fmt.Errorf("${%s}: %q is not a valid variable name", expr, name)
		}
		if strings.Contains(def, "${") {
			return "", fmt.Errorf("${%s}: nested ${...} is not supported", expr)
		}
		v, ok := lookup(name)
		switch {
		case hasDef && v == "":
			v = def
		case !ok:
			return "", fmt.Errorf("environment variable %s is not set (write ${%s:-} to allow it to be empty)", name, name)
		}
		b.WriteString(v)
		i += end + 1
	}
	return b.String(), nil
}

func validEnvName(s string) bool {
	if s == "" {
		return false
	}
	for i, r := range s {
		switch {
		case r == '_', r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}

// parseDuration parses durations such as 500ms, 10s, 5m, 2h, 7d, 1w and
// 1h30m. Units: ns, us (or µs), ms, s, m, h, d (24h) and w (7d). A plain 0
// is allowed.
func parseDuration(s string) (time.Duration, error) {
	if s == "0" {
		return 0, nil
	}
	if s == "" {
		return 0, errors.New("empty duration")
	}
	if strings.ContainsAny(s, " \t") {
		return 0, fmt.Errorf("invalid duration %q: remove the spaces (write durations like 30s, 7d or 1h30m)", s)
	}
	units := []struct {
		name string
		d    time.Duration
	}{
		{"ns", time.Nanosecond}, {"us", time.Microsecond}, {"µs", time.Microsecond},
		{"ms", time.Millisecond}, {"s", time.Second}, {"m", time.Minute},
		{"h", time.Hour}, {"d", 24 * time.Hour}, {"w", 7 * 24 * time.Hour},
	}
	var total float64
	rest := s
	for rest != "" {
		i := 0
		for i < len(rest) && (rest[i] >= '0' && rest[i] <= '9' || rest[i] == '.') {
			i++
		}
		if i == 0 {
			return 0, fmt.Errorf("invalid duration %q: expected a number at %q", s, rest)
		}
		num, err := strconv.ParseFloat(rest[:i], 64)
		if err != nil {
			return 0, fmt.Errorf("invalid duration %q: bad number %q", s, rest[:i])
		}
		rest = rest[i:]
		j := 0
		for j < len(rest) && !(rest[j] >= '0' && rest[j] <= '9' || rest[j] == '.') {
			j++
		}
		unit := rest[:j]
		rest = rest[j:]
		k := slices.IndexFunc(units, func(u struct {
			name string
			d    time.Duration
		}) bool {
			return u.name == unit
		})
		if k < 0 {
			if unit == "" {
				return 0, fmt.Errorf("invalid duration %q: a number needs a unit (ms, s, m, h or d)", s)
			}
			return 0, fmt.Errorf("invalid duration %q: unknown unit %q (use ms, s, m, h or d)", s, unit)
		}
		total += num * float64(units[k].d)
		if total > float64(1<<63-1) {
			return 0, fmt.Errorf("invalid duration %q: too long", s)
		}
	}
	return time.Duration(total), nil
}

// formatDuration writes d in the form parseDuration reads, such as 1d12h
// or 1m30s.
func formatDuration(d time.Duration) string {
	if d == 0 {
		return "0"
	}
	var b strings.Builder
	for _, u := range []struct {
		name string
		d    time.Duration
	}{{"d", 24 * time.Hour}, {"h", time.Hour}, {"m", time.Minute}, {"s", time.Second}, {"ms", time.Millisecond}, {"us", time.Microsecond}, {"ns", 1}} {
		if n := d / u.d; n > 0 {
			fmt.Fprintf(&b, "%d%s", n, u.name)
			d -= n * u.d
		}
	}
	return b.String()
}

// checkCron checks the syntax of a 5-field cron expression: minute, hour,
// day of month, month and day of week. Each field is *, a number, a range
// a-b, any of those with /step, or a comma list of them. Months and days of
// the week may be names (JAN, MON). The macros in CronMacros are accepted
// too.
func checkCron(expr string) error {
	if strings.HasPrefix(expr, "@") {
		if _, ok := CronMacros[strings.ToLower(strings.TrimSpace(expr))]; ok {
			return nil
		}
		return fmt.Errorf("unknown cron macro; use @hourly, @daily (@midnight), @weekly, @monthly or @yearly (@annually), or 5 fields")
	}
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return fmt.Errorf("a cron expression has 5 fields (minute hour day-of-month month day-of-week), not %d", len(fields))
	}
	specs := []struct {
		name     string
		min, max int
		names    []string
	}{
		{"minute", 0, 59, nil},
		{"hour", 0, 23, nil},
		{"day of month", 1, 31, nil},
		{"month", 1, 12, []string{"JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC"}},
		{"day of week", 0, 7, []string{"SUN", "MON", "TUE", "WED", "THU", "FRI", "SAT"}},
	}
	for i, f := range fields {
		sp := specs[i]
		value := func(s string) (int, error) {
			if k := slices.IndexFunc(sp.names, func(n string) bool { return strings.EqualFold(n, s) }); k >= 0 {
				return k + sp.min, nil
			}
			v, err := strconv.Atoi(s)
			if err != nil || v < sp.min || v > sp.max {
				return 0, fmt.Errorf("%s field %q: %q is not a number from %d to %d", sp.name, f, s, sp.min, sp.max)
			}
			return v, nil
		}
		for part := range strings.SplitSeq(f, ",") {
			rng, step, hasStep := strings.Cut(part, "/")
			if hasStep {
				if n, err := strconv.Atoi(step); err != nil || n < 1 {
					return fmt.Errorf("%s field %q: bad step %q", sp.name, f, step)
				}
			}
			if rng == "*" {
				continue
			}
			lo, hi, isRange := strings.Cut(rng, "-")
			a, err := value(lo)
			if err != nil {
				return err
			}
			if isRange {
				b, err := value(hi)
				if err != nil {
					return err
				}
				if a > b {
					return fmt.Errorf("%s field %q: range %s is backwards", sp.name, f, rng)
				}
			}
		}
	}
	return nil
}

// normKey folds case, "-" and "_" for matching and suggestions.
func normKey(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(strings.ToLower(s), "-", ""), "_", "")
}

// suggest returns the known key closest to key, or "" if none is close.
func suggest(key string, known []string) string {
	best, bestDist := "", 0
	k := normKey(key)
	for _, c := range known {
		dist := editDistance(k, normKey(c))
		limit := max(1, len(c)/3)
		if dist <= limit && (best == "" || dist < bestDist) {
			best, bestDist = c, dist
		}
	}
	return best
}

// editDistance is the edit distance between a and b, counting an
// insertion, a deletion, a substitution or a swap of two neighbours as one
// edit (optimal string alignment).
func editDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	d := make([][]int, len(ra)+1)
	for i := range d {
		d[i] = make([]int, len(rb)+1)
		d[i][0] = i
	}
	for j := range d[0] {
		d[0][j] = j
	}
	for i := 1; i <= len(ra); i++ {
		for j := 1; j <= len(rb); j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			d[i][j] = min(d[i-1][j]+1, d[i][j-1]+1, d[i-1][j-1]+cost)
			if i > 1 && j > 1 && ra[i-1] == rb[j-2] && ra[i-2] == rb[j-1] {
				d[i][j] = min(d[i][j], d[i-2][j-2]+1)
			}
		}
	}
	return d[len(ra)][len(rb)]
}
