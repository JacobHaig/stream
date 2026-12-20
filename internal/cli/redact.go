package cli

import (
	"bytes"
	"encoding/json"
	"github.com/uhstray-io/stream/internal/secrets"
	"regexp"
	"slices"
	"strings"
)

// redacted replaces a secret in the support bundle.
const redacted = "<redacted>"

// redactor removes secrets from what goes into a support bundle: the
// values of keys whose names say they are secret (tokens, keys,
// passwords, connection strings), the user and password of a URL,
// credentials in a URL query or a connection string, bearer tokens, and
// every literal secret it was told about (the token it called the server
// with, the secrets of stream.yaml).
type redactor struct {
	literals []string
	// vault holds the values of the {{secret:name}} references, from the
	// environment and the secrets file; each shows as <secret:name>.
	vault *secrets.Store
}

// addLiteral makes the redactor replace every occurrence of a secret
// value. Values shorter than four characters are not added: replacing
// them would damage ordinary text.
func (redact *redactor) addLiteral(secret string) {
	secret = strings.TrimSpace(secret)
	if len(secret) < 4 || secret == redacted || slices.Contains(redact.literals, secret) {
		return
	}
	redact.literals = append(redact.literals, secret)
	// Longest first, so that a secret that holds another is replaced whole.
	slices.SortFunc(redact.literals, func(left, right string) int { return len(right) - len(left) })
}

// secretKey matches the names of keys whose values are secrets. It is
// matched against the whole name in lower case, with "-" as "_".
var secretKey = regexp.MustCompile(`(^|_)(token|secret|password|passwd|pwd|passphrase|credentials?|apikey|api_key|access_key|access_key_id|private_key|secret_key|account_key|sas|sas_token|signature|sig|authorization|auth_token|connection_string|conn_str|dsn|cookie|session)($|_)`)

// isSecretKey reports whether a key's value is a secret, such as
// auth_token, secret_access_key, password, AccountKey or X-Api-Key.
func isSecretKey(name string) bool {
	normal := strings.ToLower(camelBoundary.ReplaceAllString(name, "${1}_${2}"))
	normal = strings.NewReplacer("-", "_", ".", "_", " ", "_").Replace(normal)
	return secretKey.MatchString(normal)
}

var camelBoundary = regexp.MustCompile(`([a-z0-9])([A-Z])`)

var (
	// scheme://user:password@host
	urlUserinfo = regexp.MustCompile(`([a-zA-Z][a-zA-Z0-9+.\-]*://)[^/\s:@"']+(:[^/\s@"']*)?@`)
	// name=value in a URL query or a connection string, for secret names.
	secretPair = regexp.MustCompile(`(?i)\b([a-z][a-z0-9_.\-]*)=([^&;\s"',]+)`)
	// Authorization: Bearer xyz, Basic xyz
	bearerToken = regexp.MustCompile(`(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=\-]{8,}`)
	// 'name' => 'value', a named argument of SQL such as read_files.
	namedArgument = regexp.MustCompile(`('?)([A-Za-z][A-Za-z0-9_.]*)('?\s*=>\s*)'([^']*)'`)
	// AWS access key ids.
	awsKeyID = regexp.MustCompile(`\b(AKIA|ASIA)[0-9A-Z]{16}\b`)
	// key: value on a line of YAML or a log.
	yamlPair = regexp.MustCompile(`^(\s*-?\s*"?([A-Za-z_][A-Za-z0-9_.\-]*)"?\s*:\s+)(.+)$`)
)

// secretQueryName lists the names, other than the ones isSecretKey
// knows, whose values in a URL query or connection string are secrets.
var secretQueryName = []string{"sig", "x_amz_signature", "x_amz_credential", "x_amz_security_token", "code", "key"}

// text redacts free text: one value, a line of a log, a YAML file.
func (redact *redactor) text(input string) string {
	out := redact.vault.Redact(input)
	for _, secret := range redact.literals {
		out = strings.ReplaceAll(out, secret, redacted)
	}
	out = urlUserinfo.ReplaceAllString(out, "${1}"+redacted+"@")
	out = secretPair.ReplaceAllStringFunc(out, func(pair string) string {
		name, _, _ := strings.Cut(pair, "=")
		normal := strings.NewReplacer("-", "_", ".", "_").Replace(strings.ToLower(name))
		if isSecretKey(name) || slices.Contains(secretQueryName, normal) {
			return name + "=" + redacted
		}
		return pair
	})
	out = namedArgument.ReplaceAllStringFunc(out, func(argument string) string {
		match := namedArgument.FindStringSubmatch(argument)
		if !isSecretKey(match[2]) {
			return argument
		}
		return match[1] + match[2] + match[3] + "'" + redacted + "'"
	})
	out = bearerToken.ReplaceAllString(out, "${1} "+redacted)
	return awsKeyID.ReplaceAllString(out, redacted)
}

// lines redacts a text file line by line: a line that is a JSON object is
// redacted as JSON, a "key: value" line with a secret key loses its
// value, and every line is redacted as text.
func (redact *redactor) lines(data []byte) []byte {
	var out bytes.Buffer
	for line := range strings.Lines(string(data)) {
		body, ending := strings.CutSuffix(line, "\n")
		trimmed := strings.TrimSpace(body)
		switch {
		case strings.HasPrefix(trimmed, "{") && json.Valid([]byte(trimmed)):
			body = string(redact.json([]byte(trimmed), nil))
		default:
			if match := yamlPair.FindStringSubmatch(body); match != nil && isSecretKey(match[2]) &&
				strings.Trim(strings.TrimSpace(match[3]), `"'`) != "" {
				body = match[1] + `"` + redacted + `"`
			}
			body = redact.text(body)
		}
		out.WriteString(body)
		if ending {
			out.WriteByte('\n')
		}
	}
	return out.Bytes()
}

// json redacts a JSON document: the value of a secret key, and every
// string as text. drop names members to leave out wherever they are, such
// as "sql" for --no-sql. A document that is not JSON is redacted as
// lines. The output is indented.
func (redact *redactor) json(data []byte, drop func(key string, value any) bool) []byte {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var tree any
	if err := decoder.Decode(&tree); err != nil {
		return redact.lines(data)
	}
	tree = redact.value(tree, drop)
	var out bytes.Buffer
	encoder := json.NewEncoder(&out)
	encoder.SetEscapeHTML(false)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(tree); err != nil {
		return redact.lines(data)
	}
	return out.Bytes()
}

func (redact *redactor) value(node any, drop func(key string, value any) bool) any {
	switch typed := node.(type) {
	case map[string]any:
		// {"name": "api_key", "value": "..."}: a named value whose name
		// says it is a secret, such as a parameter in the settings.
		if name, named := typed["name"].(string); named && isSecretKey(name) {
			for key, item := range typed {
				if text, isText := item.(string); isText && text != "" && key != "name" && key != "source" {
					typed[key] = redacted
				}
			}
		}
		for key, item := range typed {
			if drop != nil && drop(key, item) {
				delete(typed, key)
				continue
			}
			if isSecretKey(key) && item != nil && !isPlain(item) && item != "" {
				typed[key] = redacted
				continue
			}
			typed[key] = redact.value(item, drop)
		}
		return typed
	case []any:
		for index, item := range typed {
			typed[index] = redact.value(item, drop)
		}
		return typed
	case string:
		return redact.text(typed)
	}
	return node
}

// isPlain reports whether a JSON value is a boolean or a number: values
// such as "auth": true or "token_count": 3 say nothing secret.
func isPlain(value any) bool {
	switch value.(type) {
	case bool, json.Number, float64:
		return true
	}
	return false
}
