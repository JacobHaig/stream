package config

import (
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

// DefaultIdentity is the identity of a pipeline that names none with
// run_as. When the file does not declare it, it may read every secret and
// every storage location, as before identities existed. A file that
// declares it gives it only what it lists.
const DefaultIdentity = "default"

// AnyEntry, as an entry of Identity.Secrets or Identity.Storage, allows
// everything.
const AnyEntry = "*"

// Identity is a service identity that pipelines run as (ADR-0039). A
// pipeline runs as its identity, not as the person who asked for the
// update: the identity decides which secrets its SQL may read and which
// storage locations its sources may open. Each update records both the
// actor who asked for it and the identity it ran as.
type Identity struct {
	Name        string
	Description string
	// Secrets are the secrets the identity may read, by name. A * in an
	// entry stands for any text, so api_* allows api_key and api_token,
	// and * alone allows every secret. Names match without regard to
	// case. Empty: no secret.
	Secrets []string
	// Storage are the storage locations the identity may read outside
	// the project's own tables: read_files folders, Delta tables and
	// tables read by their path. An entry allows its location and
	// everything under it; * alone allows every location. A relative
	// path is relative to the project folder. Empty: only the project's
	// own tables.
	Storage []string
	// Open is set on the built-in default identity of a file that does
	// not declare one: it may read every secret and every location.
	Open bool
	// Line is the line of the identity in the config file, or 0.
	Line int
}

// Identity returns the identity named name, or nil. The name "" and
// DefaultIdentity always find one: the file's own "default", or the open
// built-in one.
func (cfg *Config) Identity(name string) *Identity {
	if name == "" {
		name = DefaultIdentity
	}
	for _, identity := range cfg.Identities {
		if identity.Name == name {
			return identity
		}
	}
	if name == DefaultIdentity {
		return &Identity{Name: DefaultIdentity, Open: true}
	}
	return nil
}

// AllIdentities returns every identity, DefaultIdentity first when the
// file does not declare it.
func (cfg *Config) AllIdentities() []*Identity {
	if slices.ContainsFunc(cfg.Identities, func(identity *Identity) bool { return identity.Name == DefaultIdentity }) {
		return slices.Clone(cfg.Identities)
	}
	return append([]*Identity{cfg.Identity(DefaultIdentity)}, cfg.Identities...)
}

// identityNames lists the names of every identity.
func identityNames(cfg *Config) []string {
	var names []string
	for _, identity := range cfg.AllIdentities() {
		names = append(names, identity.Name)
	}
	return names
}

// CheckIdentityName checks the name of an identity: letters, digits, "_"
// and "-", starting with a letter, as a compute pool's.
func CheckIdentityName(name string) error {
	if name == "" {
		return errors.New("an identity needs a name")
	}
	for index, char := range name {
		letter := char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z'
		if !letter && (index == 0 || !(char >= '0' && char <= '9' || char == '_' || char == '-')) {
			return fmt.Errorf("identity name %q must start with a letter and hold only letters, digits, _ and -", name)
		}
	}
	return nil
}

// AllowsSecret reports whether the identity may read the secret name.
func (identity *Identity) AllowsSecret(name string) bool {
	if identity == nil || identity.Open {
		return true
	}
	lower := strings.ToLower(name)
	for _, entry := range identity.Secrets {
		if entry == AnyEntry {
			return true
		}
		if matched, err := path.Match(strings.ToLower(entry), lower); err == nil && matched {
			return true
		}
	}
	return false
}

// AllowsLocation reports whether the identity may open the storage
// location: a URL, or a local path (made absolute against the working
// folder when it is relative).
func (identity *Identity) AllowsLocation(location string) bool {
	if identity == nil || identity.Open {
		return true
	}
	return slices.ContainsFunc(identity.Storage, func(entry string) bool {
		return entry == AnyEntry || LocationUnder(location, entry)
	})
}

// LocationUnder reports whether location is base or a place under it. A
// URL's query is not part of its place. Local paths are compared as
// absolute, clean paths.
func LocationUnder(location, base string) bool {
	location, base = placeOf(location), placeOf(base)
	if location == base {
		return true
	}
	separator := "/"
	if !isURL(base) {
		separator = string(filepath.Separator)
	}
	return strings.HasPrefix(location, strings.TrimSuffix(base, separator)+separator)
}

// placeOf is a location without its query and trailing separator: a URL
// with its scheme in lower case, a file:// URL as its path, and a local
// path absolute and clean.
func placeOf(location string) string {
	location, _, _ = strings.Cut(location, "?")
	if after, isFile := strings.CutPrefix(location, "file://"); isFile {
		location = filepath.FromSlash(after)
	}
	if isURL(location) {
		scheme, rest, _ := strings.Cut(location, "://")
		return strings.ToLower(scheme) + "://" + strings.TrimRight(rest, "/")
	}
	if absolute, err := filepath.Abs(location); err == nil {
		location = absolute
	}
	return filepath.Clean(location)
}

// identities decodes the identities key: one mapping per identity, by
// name.
func (dec *decoder) identities(block *node, cfg *Config) {
	if block.null {
		return
	}
	if block.kind != mapNode {
		dec.errorf(block, "identities must be a mapping of identity names to identities, not %s", block.describe())
		return
	}
	for index, key := range block.keys {
		name := key.value
		if err := CheckIdentityName(name); err != nil {
			dec.errorf(key, "identities: %v", err)
			continue
		}
		what := "identities." + name
		identity := &Identity{Name: name, Line: key.line}
		dec.mapping(block.vals[index], what, identityKeys, func(field string, value *node) {
			place := what + "." + field
			switch field {
			case "description":
				dec.str(value, place, &identity.Description)
			case "secrets":
				for _, entry := range dec.list(value, place) {
					if entry != AnyEntry {
						if err := CheckSecretName(strings.ReplaceAll(entry, AnyEntry, "_")); err != nil {
							dec.errorf(value, "%s: %v", place, err)
							continue
						}
					}
					identity.Secrets = append(identity.Secrets, entry)
				}
			case "storage":
				for _, entry := range dec.list(value, place) {
					if entry != AnyEntry {
						dec.checkLocation(value, place, entry)
					}
					identity.Storage = append(identity.Storage, entry)
				}
			}
		})
		cfg.Identities = append(cfg.Identities, identity)
	}
}

// checkIdentities reports a pipeline, or the defaults, that names an
// identity the file does not declare.
func (dec *decoder) checkIdentities(root *node, cfg *Config, chosen *chosenTarget) {
	check := func(place *node, what, name string) {
		if name != "" && cfg.Identity(name) == nil {
			dec.errorf(place, "%s.run_as: unknown identity %q (identities: %s)", what, name, strings.Join(identityNames(cfg), ", "))
		}
	}
	for _, block := range []*node{targetBlock(chosen), root} {
		if block == nil || block.kind != mapNode {
			continue
		}
		if defaults := block.get("defaults"); defaults != nil && defaults.kind == mapNode {
			if value := defaults.get("run_as"); value != nil && !value.null {
				check(value, "defaults", cfg.Defaults.RunAs)
				break
			}
		}
	}
	for _, pipeline := range cfg.Pipelines {
		check(&node{line: pipeline.Line, col: 1}, "pipeline "+pipeline.Name, pipeline.RunAs)
	}
}

// resolveIdentities makes the local storage paths of every identity
// absolute against the project folder.
func (cfg *Config) resolveIdentities(root string) {
	for _, identity := range cfg.Identities {
		for index, entry := range identity.Storage {
			if entry != AnyEntry {
				identity.Storage[index] = absLocation(root, entry)
			}
		}
	}
}
