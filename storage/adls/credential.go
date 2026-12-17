package adls

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
)

// credential authorizes requests to one storage account. Exactly one of key
// and sas is set. Keep it behind a pointer, so that printing a struct that
// holds one prints an address and not the secret.
type credential struct {
	account string
	key     []byte
	sas     url.Values
}

// credentialFor reads the credential of account from the environment. Its
// errors name the variables and never repeat their values.
func credentialFor(account string) (*credential, error) {
	sasName := "STREAM_ADLS_SAS_" + strings.ToUpper(account)
	keyName := "STREAM_ADLS_KEY_" + strings.ToUpper(account)
	sas := strings.TrimSpace(os.Getenv(sasName))
	key := strings.TrimSpace(os.Getenv(keyName))
	switch {
	case sas != "" && key != "":
		return nil, fmt.Errorf("adls: both %s and %s are set; set one of them", sasName, keyName)
	case sas != "":
		values, err := url.ParseQuery(strings.TrimPrefix(sas, "?"))
		if err != nil || values.Get("sig") == "" || values.Get("sv") == "" {
			return nil, fmt.Errorf("adls: %s does not hold a SAS token (sv=...&sig=...)", sasName)
		}
		return &credential{account: account, sas: values}, nil
	case key != "":
		secret, err := base64.StdEncoding.DecodeString(key)
		if err != nil {
			return nil, fmt.Errorf("adls: %s does not hold an account key: it is not base64", keyName)
		}
		return &credential{account: account, key: secret}, nil
	}
	return nil, fmt.Errorf("adls: no credential for storage account %q: set %s or %s in the server's environment",
		account, sasName, keyName)
}

// authorize adds the credential to req: a SAS goes into the query, a key
// signs the request and stays here.
func (creds *credential) authorize(req *http.Request, now time.Time) {
	if creds.sas != nil {
		query := maps.Clone(creds.sas)
		maps.Copy(query, req.URL.Query())
		req.URL.RawQuery = encodeQuery(query)
		return
	}
	req.Header.Set("x-ms-date", now.UTC().Format(http.TimeFormat))
	mac := hmac.New(sha256.New, creds.key)
	mac.Write([]byte(stringToSign(creds.account, req)))
	req.Header.Set("Authorization", "SharedKey "+creds.account+":"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
}

// stringToSign builds the Shared Key string of a request with no body. See
// https://learn.microsoft.com/rest/api/storageservices/authorize-with-shared-key
func stringToSign(account string, req *http.Request) string {
	var text strings.Builder
	text.WriteString(req.Method + "\n")
	for _, name := range []string{
		"Content-Encoding", "Content-Language", "Content-Length", "Content-MD5", "Content-Type", "Date",
		"If-Modified-Since", "If-Match", "If-None-Match", "If-Unmodified-Since", "Range",
	} {
		text.WriteString(req.Header.Get(name) + "\n")
	}
	for _, name := range slices.Sorted(maps.Keys(req.Header)) {
		if lower := strings.ToLower(name); strings.HasPrefix(lower, "x-ms-") {
			text.WriteString(lower + ":" + req.Header.Get(name) + "\n")
		}
	}
	text.WriteString("/" + account + req.URL.EscapedPath())
	query := req.URL.Query()
	for _, name := range slices.Sorted(maps.Keys(query)) {
		text.WriteString("\n" + strings.ToLower(name) + ":" + strings.Join(slices.Sorted(slices.Values(query[name])), ","))
	}
	return text.String()
}

// encodeQuery is query.Encode with a space as %20, which means a space
// everywhere, and not as '+', which some servers read as a plus sign.
func encodeQuery(query url.Values) string {
	return strings.ReplaceAll(query.Encode(), "+", "%20")
}
