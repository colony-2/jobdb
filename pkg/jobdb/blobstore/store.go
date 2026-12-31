package blobstore

import (
	"context"
	"io"
)

// BlobStore stores large artifact bytes outside the rowstore.
type BlobStore interface {
	Save(ctx context.Context, body io.Reader) (string, error)
	Open(blobPath string) (io.ReadCloser, error)
	Delete(blobPath string) error
}
