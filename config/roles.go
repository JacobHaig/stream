package config

import (
	"fmt"
	"slices"
	"strings"
)

// Role is what a bearer token may do on the server. Each role can do
// everything the role before it can (ADR-0030):
//
//   - viewer reads everything the API shows. No role reads a secret's
//     value: the server masks them in every answer.
//   - operator also runs, pauses, resumes and cancels pipelines, and
//     starts a one-off run that does not change the definition (another
//     compute pool, for example).
//   - editor also changes, resets and rolls back settings, saves and
//     deploys from the editor, asks for a full refresh, and starts a
//     one-off run that changes the definition (other parameters).
//   - admin can do everything, including what only an admin may do in
//     the future (token management).
type Role string

// The roles, from the one that can do the least to the one that can do
// the most.
const (
	RoleViewer   Role = "viewer"
	RoleOperator Role = "operator"
	RoleEditor   Role = "editor"
	RoleAdmin    Role = "admin"
)

// Roles are the roles in order: each can do what the ones before it can.
var Roles = []Role{RoleViewer, RoleOperator, RoleEditor, RoleAdmin}

// RoleNames are the roles as stream.yaml spells them.
var RoleNames = []string{string(RoleViewer), string(RoleOperator), string(RoleEditor), string(RoleAdmin)}

// DefaultRole is the role of a token written in the short form
// (`alice: ${ALICE_TOKEN}`), of auth_token and of STREAM_TOKEN: admin, so
// a config written before roles existed keeps working as it did.
const DefaultRole = RoleAdmin

// ParseRole returns the role a name spells, in any case.
func ParseRole(name string) (Role, error) {
	for _, role := range Roles {
		if strings.EqualFold(string(role), strings.TrimSpace(name)) {
			return role, nil
		}
	}
	return "", fmt.Errorf("role %q is not a role; the roles are %s", name, strings.Join(RoleNames, ", "))
}

// rank is the place of a role in Roles; -1 for no role.
func (role Role) rank() int { return slices.Index(Roles, role) }

// Valid reports whether role is one of Roles.
func (role Role) Valid() bool { return role.rank() >= 0 }

// Allows reports whether a token with this role may do what needs the
// role needed.
func (role Role) Allows(needed Role) bool { return role.Valid() && role.rank() >= needed.rank() }

// NamedToken is a bearer token with the name of who uses it, what that
// person may do (Role), and on which pipelines (Pipelines).
type NamedToken struct {
	Name  string
	Token Secret
	// Role is what the token may do. The short form of server.tokens
	// gives DefaultRole.
	Role Role
	// Pipelines, when not empty, are the only pipelines the role applies
	// to. On any other pipeline the token is a viewer: it reads, but
	// changes nothing. Empty: every pipeline.
	Pipelines []string
}

// RoleOn returns what the token may do on a pipeline: its role there, or
// viewer on a pipeline out of its scope. An empty pipeline asks about
// what is not tied to one pipeline, which a token with a scope may do
// only as a viewer.
func (named NamedToken) RoleOn(pipeline string) Role {
	if len(named.Pipelines) == 0 || pipeline != "" && slices.Contains(named.Pipelines, pipeline) {
		return named.Role
	}
	return RoleViewer
}

// checkAccess checks a token's role and pipelines.
func (named NamedToken) checkAccess() error {
	if !named.Role.Valid() {
		return fmt.Errorf("server.tokens.%s.role %q is not a role; the roles are %s", named.Name, named.Role, strings.Join(RoleNames, ", "))
	}
	seen := map[string]bool{}
	for _, pipeline := range named.Pipelines {
		if strings.TrimSpace(pipeline) == "" {
			return fmt.Errorf("server.tokens.%s.pipelines has an empty name", named.Name)
		}
		if seen[pipeline] {
			return fmt.Errorf("server.tokens.%s.pipelines names %s twice", named.Name, pipeline)
		}
		seen[pipeline] = true
	}
	return nil
}
