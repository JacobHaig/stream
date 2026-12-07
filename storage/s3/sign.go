package s3

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

// Signature Version 4, header-based authentication, as described in the AWS
// documentation "Authenticating Requests: Using the Authorization Header".
//
// Payload choice: the client always signs the SHA-256 of the payload rather
// than sending UNSIGNED-PAYLOAD. PutObject needs a Content-Length and retries
// need a re-readable body, so the body is buffered in memory anyway, and
// hashing a buffer is cheap next to the network. In return S3 verifies the
// payload end to end, which also protects plain-HTTP endpoints such as a
// local MinIO, where UNSIGNED-PAYLOAD would give no integrity at all.

const (
	signAlgorithm    = "AWS4-HMAC-SHA256"
	signService      = "s3"
	amzDateLayout    = "20060102T150405Z"
	emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

// unsignedHeaders are never signed: proxies and the HTTP stack may change
// them, or Go sets them outside req.Header.
var unsignedHeaders = map[string]bool{
	"authorization":     true,
	"user-agent":        true,
	"content-length":    true,
	"accept-encoding":   true,
	"expect":            true,
	"connection":        true,
	"transfer-encoding": true,
	"x-amzn-trace-id":   true,
}

type signer struct {
	creds  Credentials
	region string
}

// sign adds the X-Amz-Date, X-Amz-Content-Sha256, X-Amz-Security-Token (if
// there is a session token) and Authorization headers to req. payloadHash is
// the hex SHA-256 of the body. sign also sets req.URL.RawPath to the
// canonical encoding of the path, so that the path sent is the path signed.
func (s signer) sign(req *http.Request, payloadHash string, now time.Time) {
	amzDate := now.UTC().Format(amzDateLayout)
	req.Header.Set("X-Amz-Date", amzDate)
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	if s.creds.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", s.creds.SessionToken)
	}
	req.URL.RawPath = canonicalURI(req.URL.Path)

	creq, signedHeaders := canonicalRequest(req, payloadHash)
	scope := amzDate[:8] + "/" + s.region + "/" + signService + "/aws4_request"
	sts := stringToSign(amzDate, scope, creq)
	key := signingKey(s.creds.SecretAccessKey, amzDate[:8], s.region, signService)
	sig := hex.EncodeToString(hmacSHA256(key, sts))
	req.Header.Set("Authorization", signAlgorithm+
		" Credential="+s.creds.AccessKeyID+"/"+scope+
		", SignedHeaders="+signedHeaders+
		", Signature="+sig)
}

// canonicalRequest returns the SigV4 canonical request for req and the
// semicolon-separated list of signed header names.
func canonicalRequest(req *http.Request, payloadHash string) (creq, signedHeaders string) {
	host := req.Host
	if host == "" {
		host = req.URL.Host
	}
	values := map[string]string{"host": host}
	for name, vs := range req.Header {
		lname := strings.ToLower(name)
		if unsignedHeaders[lname] || lname == "host" {
			continue
		}
		trimmed := make([]string, len(vs))
		for i, v := range vs {
			trimmed[i] = strings.Join(strings.Fields(v), " ")
		}
		values[lname] = strings.Join(trimmed, ",")
	}
	names := make([]string, 0, len(values))
	for n := range values {
		names = append(names, n)
	}
	slices.Sort(names)

	var b strings.Builder
	b.WriteString(req.Method)
	b.WriteByte('\n')
	b.WriteString(canonicalURI(req.URL.Path))
	b.WriteByte('\n')
	b.WriteString(canonicalQuery(req.URL.Query()))
	b.WriteByte('\n')
	for _, n := range names {
		b.WriteString(n)
		b.WriteByte(':')
		b.WriteString(values[n])
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	signedHeaders = strings.Join(names, ";")
	b.WriteString(signedHeaders)
	b.WriteByte('\n')
	b.WriteString(payloadHash)
	return b.String(), signedHeaders
}

func stringToSign(amzDate, scope, canonicalRequest string) string {
	h := sha256.Sum256([]byte(canonicalRequest))
	return signAlgorithm + "\n" + amzDate + "\n" + scope + "\n" + hex.EncodeToString(h[:])
}

func signingKey(secret, date, region, service string) []byte {
	k := hmacSHA256([]byte("AWS4"+secret), date)
	k = hmacSHA256(k, region)
	k = hmacSHA256(k, service)
	return hmacSHA256(k, "aws4_request")
}

func hmacSHA256(key []byte, data string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(data))
	return m.Sum(nil)
}

// canonicalURI encodes a decoded path the way S3 expects: every byte except
// the unreserved characters and '/' is percent-encoded, once. (Unlike other
// AWS services, S3 does not double-encode or normalize the path.)
func canonicalURI(path string) string {
	if path == "" {
		return "/"
	}
	return uriEncode(path, false)
}

// canonicalQuery sorts parameters by name, then value, and encodes both.
func canonicalQuery(q url.Values) string {
	type pair struct{ k, v string }
	var pairs []pair
	for k, vs := range q {
		ek := uriEncode(k, true)
		for _, v := range vs {
			pairs = append(pairs, pair{ek, uriEncode(v, true)})
		}
	}
	slices.SortFunc(pairs, func(a, b pair) int {
		if c := strings.Compare(a.k, b.k); c != 0 {
			return c
		}
		return strings.Compare(a.v, b.v)
	})
	parts := make([]string, len(pairs))
	for i, p := range pairs {
		parts[i] = p.k + "=" + p.v
	}
	return strings.Join(parts, "&")
}

// uriEncode percent-encodes every byte of s except A-Z, a-z, 0-9, '-', '.',
// '_', '~' and, when encodeSlash is false, '/'. Hex digits are upper case.
func uriEncode(s string, encodeSlash bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case 'A' <= c && c <= 'Z', 'a' <= c && c <= 'z', '0' <= c && c <= '9',
			c == '-', c == '.', c == '_', c == '~', c == '/' && !encodeSlash:
			b.WriteByte(c)
		default:
			b.WriteByte('%')
			b.WriteByte(hexDigits[c>>4])
			b.WriteByte(hexDigits[c&15])
		}
	}
	return b.String()
}
