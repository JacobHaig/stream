package s3

import (
	"encoding/xml"
	"fmt"
	"io"
	"net/http"

	"github.com/uhstray-io/stream/storage"
)

// Error is a non-2xx response from S3.
//
// errors.Is(err, storage.ErrNotExist) holds for a missing key (NoSuchKey) and
// for any 404 to a HEAD request. errors.Is(err, storage.ErrExists) holds for
// a failed If-None-Match precondition (412). A missing bucket (NoSuchBucket)
// matches neither for GET, PUT, DELETE and List, so a configuration error is
// not mistaken for a missing object. HEAD (Stat) is the exception: its 404
// has no body, so a missing bucket cannot be told from a missing key and
// matches ErrNotExist. Real S3 behaves the same way.
type Error struct {
	Op         string // S3 operation, e.g. "GetObject"
	Bucket     string
	Key        string
	StatusCode int
	Code       string // S3 error code, e.g. "NoSuchKey"; for bodiless responses, derived from the status
	Message    string
	RequestID  string
	Region     string // from x-amz-bucket-region, set on wrong-region redirects
}

func (e *Error) Error() string {
	res := e.Bucket
	if e.Key != "" {
		res += "/" + e.Key
	}
	msg := fmt.Sprintf("s3: %s %s: %d %s", e.Op, res, e.StatusCode, e.Code)
	if e.Message != "" {
		msg += ": " + e.Message
	}
	if e.Region != "" {
		msg += " (bucket is in region " + e.Region + ")"
	}
	if e.RequestID != "" {
		msg += " (request id " + e.RequestID + ")"
	}
	return msg
}

// Is maps S3 errors onto the storage sentinels.
func (e *Error) Is(target error) bool {
	switch target {
	case storage.ErrNotExist:
		return e.Code == "NoSuchKey" || (e.StatusCode == http.StatusNotFound && e.Code == "NotFound")
	case storage.ErrExists:
		return e.StatusCode == http.StatusPreconditionFailed
	}
	return false
}

func (e *Error) retryable() bool {
	switch e.Code {
	case "SlowDown", "RequestTimeout", "InternalError", "ServiceUnavailable", "Throttling",
		"ThrottlingException", "OperationAborted":
		return true
	case "ConditionalRequestConflict":
		// A concurrent conditional write to the same key is in flight; S3
		// asks the client to retry, and the retry then sees 412 or wins.
		return true
	}
	return e.StatusCode >= 500 || e.StatusCode == http.StatusTooManyRequests
}

type errorBody struct {
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	RequestID string `xml:"RequestId"`
	Region    string `xml:"Region"`
}

// readError builds an *Error from a non-2xx response and closes its body.
func (c *Client) readError(r *request, resp *http.Response) *Error {
	defer drain(resp.Body)
	e := &Error{
		Op:         r.op,
		Bucket:     r.bucket,
		Key:        r.key,
		StatusCode: resp.StatusCode,
		RequestID:  resp.Header.Get("X-Amz-Request-Id"),
		Region:     resp.Header.Get("X-Amz-Bucket-Region"),
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	var body errorBody
	if len(data) > 0 && xml.Unmarshal(data, &body) == nil {
		e.Code, e.Message = body.Code, body.Message
		if body.RequestID != "" {
			e.RequestID = body.RequestID
		}
		if body.Region != "" {
			e.Region = body.Region
		}
	}
	if e.Code == "" {
		switch resp.StatusCode {
		case http.StatusNotFound:
			// A HEAD reply never has a body, so its 404 cannot say
			// whether the key or the bucket is missing, and Stat takes it
			// for the key. For every other method a 404 with no S3 error
			// body is not evidence that the key is absent: a wrong
			// endpoint or a proxy answers that way, and reading it as
			// absent turns a log that stops short, or a folder that is
			// not there, into the truth. See the Error doc.
			if r.method == http.MethodHead {
				e.Code = "NotFound"
			} else {
				e.Code = "NotFoundWithoutBody"
			}
		case http.StatusPreconditionFailed:
			e.Code = "PreconditionFailed"
		case http.StatusForbidden:
			e.Code = "Forbidden"
		case http.StatusMovedPermanently, http.StatusTemporaryRedirect:
			e.Code = "PermanentRedirect"
		default:
			e.Code = http.StatusText(resp.StatusCode)
		}
	}
	return e
}
