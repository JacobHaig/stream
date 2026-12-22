package adls

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"

	"github.com/uhstray-io/stream/storage"
)

// Put replaces a block blob in one request. No staging path or rename
// can expose part of the file to a reader.
func (bucket *Bucket) Put(ctx context.Context, key string, body io.Reader) error {
	return bucket.put(ctx, key, body, false)
}

// PutIfAbsent claims the name in the same request that writes the bytes.
// A lost success followed by a conflict is ErrExists, as allowed by Bucket.
// The copy reads back a contested commit before accepting it.
func (bucket *Bucket) PutIfAbsent(ctx context.Context, key string, body io.Reader) error {
	return bucket.put(ctx, key, body, true)
}

func (bucket *Bucket) put(ctx context.Context, key string, body io.Reader, create bool) error {
	if !bucket.client.blob {
		return refuseWrite()
	}
	if err := storage.ValidateKey(key); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Put Blob accepts up to 5000 MiB in this service version.
	const maximum = 5000 << 20
	data, err := io.ReadAll(io.LimitReader(body, maximum+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maximum {
		return fmt.Errorf("adls: %s exceeds the 5000 MiB single Put Blob limit", key)
	}
	header := http.Header{"X-Ms-Blob-Type": {"BlockBlob"}}
	if create {
		header.Set("If-None-Match", "*")
	}
	resp, err := bucket.client.send(ctx, &request{operation: "PutBlob", method: http.MethodPut, container: bucket.container, key: key, body: data, header: header})
	if err != nil {
		var failure *Error
		if create && errors.As(err, &failure) && failure.blobExists() {
			return fmt.Errorf("%w: %w", err, storage.ErrExists)
		}
		return err
	}
	return resp.Body.Close()
}

// A lease failure can also return 409 or 412. Only a failed existence
// check lets a caller take an immutable checkpoint as already written.
func (failure *Error) blobExists() bool {
	return failure.StatusCode == http.StatusConflict && failure.Code == "BlobAlreadyExists" ||
		failure.StatusCode == http.StatusPreconditionFailed && failure.Code == "ConditionNotMet"
}

// Delete succeeds when the blob is already gone.
func (bucket *Bucket) Delete(ctx context.Context, key string) error {
	if !bucket.client.blob {
		return refuseWrite()
	}
	if err := storage.ValidateKey(key); err != nil {
		return err
	}
	resp, err := bucket.client.send(ctx, &request{operation: "DeleteBlob", method: http.MethodDelete, container: bucket.container, key: key})
	if errors.Is(err, storage.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return resp.Body.Close()
}

func refuseWrite() error {
	return fmt.Errorf("adls: the store is read-only (Blob writes are disabled for this account): %w", fs.ErrPermission)
}

type blobListing struct {
	XMLName xml.Name `xml:"EnumerationResults"`
	Blobs   *struct {
		Entries []struct {
			Name struct {
				Text    string `xml:",chardata"`
				Encoded bool   `xml:"Encoded,attr"`
			}
			Properties struct {
				Length       string `xml:"Content-Length"`
				Modified     string `xml:"Last-Modified"`
				Etag         string
				ResourceType string
			}
		} `xml:"Blob"`
	}
	NextMarker *string
}

func (bucket *Bucket) blobPage(ctx context.Context, query url.Values) ([]storage.ObjectInfo, string, error) {
	resp, err := bucket.client.send(ctx, &request{operation: "ListBlobs", method: http.MethodGet, container: bucket.container, query: query})
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	var page blobListing
	if err := xml.NewDecoder(resp.Body).Decode(&page); err != nil {
		return nil, "", fmt.Errorf("adls: ListBlobs: %w", err)
	}
	if page.Blobs == nil || page.NextMarker == nil {
		return nil, "", errors.New("adls: ListBlobs: missing Blobs or NextMarker")
	}
	var infos []storage.ObjectInfo
	for _, entry := range page.Blobs.Entries {
		props := entry.Properties
		if strings.EqualFold(props.ResourceType, "directory") {
			continue
		}
		key := entry.Name.Text
		if entry.Name.Encoded {
			key, err = url.PathUnescape(key)
			if err != nil {
				return nil, "", fmt.Errorf("adls: ListBlobs: %w", err)
			}
		}
		if key == "" {
			return nil, "", errors.New("adls: ListBlobs: empty blob name")
		}
		info, err := objectInfo(key, props.Length, props.Etag, props.Modified)
		if err != nil {
			return nil, "", fmt.Errorf("adls: ListBlobs: %w", err)
		}
		infos = append(infos, info)
	}
	return infos, *page.NextMarker, nil
}
