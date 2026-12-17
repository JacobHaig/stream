package adls

import (
	"net/http"
	"testing"
	"time"
)

// The request and the string come from Microsoft's Shared Key reference. The
// reference does not give the key of its example, so the signature was worked
// out apart from this code, with openssl:
//
//	printf %s "$STRING" | openssl dgst -sha256 -mac HMAC -macopt key:secret -binary | base64
func TestSharedKeyReferenceExample(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "http://myaccount.blob.core.windows.net/mycontainer?restype=container&comp=metadata&timeout=20", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-ms-version", "2015-02-21")
	creds := &credential{account: "myaccount", key: []byte("secret")}
	creds.authorize(req, time.Date(2015, time.June, 26, 23, 39, 12, 0, time.UTC))
	const want = "GET\n\n\n\n\n\n\n\n\n\n\n\nx-ms-date:Fri, 26 Jun 2015 23:39:12 GMT\nx-ms-version:2015-02-21\n" +
		"/myaccount/mycontainer\ncomp:metadata\nrestype:container\ntimeout:20"
	if got := stringToSign("myaccount", req); got != want {
		t.Errorf("string to sign:\n got %q\nwant %q", got, want)
	}
	const signature = "SharedKey myaccount:u782AEZSCdPgGXSvCImAdStQSg/O3eLX2iiw+7vs9ws="
	if got := req.Header.Get("Authorization"); got != signature {
		t.Errorf("Authorization = %q, want %q", got, signature)
	}
}
