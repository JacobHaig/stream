package s3

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// The values in this file are the published example for a GET Object
// request in the AWS documentation "Authenticating Requests: Using the
// Authorization Header (AWS Signature Version 4)", section "Examples".
const (
	exampleAccessKey = "AKIAIOSFODNN7EXAMPLE"
	exampleSecretKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
)

var exampleTime = time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC)

func TestSignAWSGetObjectExample(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Range", "bytes=0-9")
	s := signer{creds: Credentials{AccessKeyID: exampleAccessKey, SecretAccessKey: exampleSecretKey}, region: "us-east-1"}
	s.sign(req, emptyPayloadHash, exampleTime)

	wantCanonical := strings.Join([]string{
		"GET",
		"/test.txt",
		"",
		"host:examplebucket.s3.amazonaws.com",
		"range:bytes=0-9",
		"x-amz-content-sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		"x-amz-date:20130524T000000Z",
		"",
		"host;range;x-amz-content-sha256;x-amz-date",
		"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	}, "\n")
	gotCanonical, signed := canonicalRequest(req, emptyPayloadHash)
	if gotCanonical != wantCanonical {
		t.Errorf("canonical request:\n%s\nwant:\n%s", gotCanonical, wantCanonical)
	}
	if signed != "host;range;x-amz-content-sha256;x-amz-date" {
		t.Errorf("signed headers = %q", signed)
	}

	wantSTS := strings.Join([]string{
		"AWS4-HMAC-SHA256",
		"20130524T000000Z",
		"20130524/us-east-1/s3/aws4_request",
		"7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972",
	}, "\n")
	if got := stringToSign("20130524T000000Z", "20130524/us-east-1/s3/aws4_request", gotCanonical); got != wantSTS {
		t.Errorf("string to sign:\n%s\nwant:\n%s", got, wantSTS)
	}

	wantAuth := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, " +
		"Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if got := req.Header.Get("Authorization"); got != wantAuth {
		t.Errorf("Authorization:\n%s\nwant:\n%s", got, wantAuth)
	}
}

func TestSignSessionTokenIsSigned(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://b.s3.amazonaws.com/k", nil)
	s := signer{creds: Credentials{AccessKeyID: "AK", SecretAccessKey: "SK", SessionToken: "TOKEN"}, region: "eu-west-1"}
	s.sign(req, emptyPayloadHash, exampleTime)
	if req.Header.Get("X-Amz-Security-Token") != "TOKEN" {
		t.Fatal("session token header missing")
	}
	if !strings.Contains(req.Header.Get("Authorization"), "x-amz-security-token") {
		t.Errorf("session token not in signed headers: %s", req.Header.Get("Authorization"))
	}
}

func TestURIEncode(t *testing.T) {
	cases := []struct {
		in    string
		slash bool
		want  string
	}{
		{"/a b/c+d", false, "/a%20b/c%2Bd"},
		{"a/b", true, "a%2Fb"},
		{"AZaz09-._~", true, "AZaz09-._~"},
		{"日", false, "%E6%97%A5"},
		{"=&?#%*", true, "%3D%26%3F%23%25%2A"},
	}
	for _, c := range cases {
		if got := uriEncode(c.in, c.slash); got != c.want {
			t.Errorf("uriEncode(%q, %v) = %q, want %q", c.in, c.slash, got, c.want)
		}
	}
}

func TestCanonicalQuery(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://h/?prefix=a%20b%2Fc&list-type=2&b=2&b=1&empty=", nil)
	got := canonicalQuery(req.URL.Query())
	want := "b=1&b=2&empty=&list-type=2&prefix=a%20b%2Fc"
	if got != want {
		t.Errorf("canonicalQuery = %q, want %q", got, want)
	}
}

// The other three examples from the same AWS page: PUT Object, GET Bucket
// Lifecycle and GET Bucket (List Objects).
func TestSignAWSOtherExamples(t *testing.T) {
	cases := []struct {
		name, method, url, payloadHash string
		headers                        map[string]string
		wantSigned, wantSig            string
	}{
		{
			name:        "PutObject",
			method:      http.MethodPut,
			url:         "https://examplebucket.s3.amazonaws.com/test$file.text",
			payloadHash: "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072", // "Welcome to Amazon S3."
			headers: map[string]string{
				"Date":                "Fri, 24 May 2013 00:00:00 GMT",
				"X-Amz-Storage-Class": "REDUCED_REDUNDANCY",
			},
			wantSigned: "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class",
			wantSig:    "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd",
		},
		{
			name:        "GetBucketLifecycle",
			method:      http.MethodGet,
			url:         "https://examplebucket.s3.amazonaws.com/?lifecycle",
			payloadHash: emptyPayloadHash,
			wantSigned:  "host;x-amz-content-sha256;x-amz-date",
			wantSig:     "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543",
		},
		{
			name:        "ListObjects",
			method:      http.MethodGet,
			url:         "https://examplebucket.s3.amazonaws.com/?max-keys=2&prefix=J",
			payloadHash: emptyPayloadHash,
			wantSigned:  "host;x-amz-content-sha256;x-amz-date",
			wantSig:     "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7",
		},
	}
	s := signer{creds: Credentials{AccessKeyID: exampleAccessKey, SecretAccessKey: exampleSecretKey}, region: "us-east-1"}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req, err := http.NewRequest(c.method, c.url, nil)
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range c.headers {
				req.Header.Set(k, v)
			}
			s.sign(req, c.payloadHash, exampleTime)
			want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
				"SignedHeaders=" + c.wantSigned + ", Signature=" + c.wantSig
			if got := req.Header.Get("Authorization"); got != want {
				creq, _ := canonicalRequest(req, c.payloadHash)
				t.Errorf("Authorization:\n%s\nwant:\n%s\ncanonical request:\n%s", got, want, creq)
			}
		})
	}
}
