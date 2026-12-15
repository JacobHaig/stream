package storage

import (
	"context"
	"fmt"
	"io"
	"iter"
	"strings"
)

// Sub returns a Bucket that sees only the objects of b under prefix. Key k in
// the returned bucket is key prefix+"/"+k in b. Keys listed from the returned
// bucket have the prefix removed.
//
// The prefix follows the key rules; a trailing '/' is allowed and ignored. An
// empty prefix returns b itself.
func Sub(b Bucket, prefix string) (Bucket, error) {
	prefix = strings.TrimSuffix(prefix, "/")
	if prefix == "" {
		return b, nil
	}
	if err := ValidateKey(prefix); err != nil {
		return nil, fmt.Errorf("storage: sub prefix: %w", err)
	}
	if s, ok := b.(*subBucket); ok {
		return &subBucket{parent: s.parent, prefix: s.prefix + prefix + "/"}, nil
	}
	return &subBucket{parent: b, prefix: prefix + "/"}, nil
}

type subBucket struct {
	parent Bucket
	prefix string // ends with '/'
}

func (s *subBucket) full(key string) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	return s.prefix + key, nil
}

func (s *subBucket) List(ctx context.Context, prefix string) iter.Seq2[ObjectInfo, error] {
	return func(yield func(ObjectInfo, error) bool) {
		for info, err := range s.parent.List(ctx, s.prefix+prefix) {
			if err != nil {
				yield(ObjectInfo{}, err)
				return
			}
			info.Key = strings.TrimPrefix(info.Key, s.prefix)
			if !yield(info, nil) {
				return
			}
		}
	}
}

func (s *subBucket) Open(ctx context.Context, key string) (io.ReadCloser, error) {
	k, err := s.full(key)
	if err != nil {
		return nil, err
	}
	return s.parent.Open(ctx, k)
}

// OpenRange implements RangeOpener through the parent bucket. It calls the
// package function, so a sub-bucket of a backend that cannot read ranges
// still reads them, from the start of the object.
func (sub *subBucket) OpenRange(ctx context.Context, key string, offset, length int64) (io.ReadCloser, error) {
	if err := ValidateRange(offset, length); err != nil {
		return nil, err
	}
	parentKey, err := sub.full(key)
	if err != nil {
		return nil, err
	}
	return OpenRange(ctx, sub.parent, parentKey, offset, length)
}

func (s *subBucket) Stat(ctx context.Context, key string) (ObjectInfo, error) {
	k, err := s.full(key)
	if err != nil {
		return ObjectInfo{}, err
	}
	info, err := s.parent.Stat(ctx, k)
	info.Key = key
	return info, err
}

func (s *subBucket) Put(ctx context.Context, key string, r io.Reader) error {
	k, err := s.full(key)
	if err != nil {
		return err
	}
	return s.parent.Put(ctx, k, r)
}

func (s *subBucket) PutIfAbsent(ctx context.Context, key string, r io.Reader) error {
	k, err := s.full(key)
	if err != nil {
		return err
	}
	return s.parent.PutIfAbsent(ctx, k, r)
}

func (s *subBucket) Delete(ctx context.Context, key string) error {
	k, err := s.full(key)
	if err != nil {
		return err
	}
	return s.parent.Delete(ctx, k)
}
