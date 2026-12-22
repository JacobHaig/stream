//go:build !darwin && !linux

package files

import "github.com/uhstray-io/stream/storage"

type folderWatch struct{}

func watchFlat(bucket storage.Bucket) *folderWatch { return nil }
func (*folderWatch) unchanged() bool               { return false }
