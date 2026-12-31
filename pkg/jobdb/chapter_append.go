package jobdb

import (
	"context"
	"errors"
)

// ChapterKind selects the chapter append variant. The zero value is numbered.
type ChapterKind string

const (
	ChapterNumbered  ChapterKind = "numbered"
	ChapterInterlude ChapterKind = "interlude"
)

var ErrInvalidChapterAppend = errors.New("invalid chapter append")

// AppendChapterRequest contains exactly one write variant. Interludes require
// an explicit kind and anchor; use a pointer to zero to target chapter zero.
type AppendChapterRequest struct {
	Kind      ChapterKind
	Numbered  *PutChapterRequest
	Interlude *AppendInterludeRequest
}

// AppendChapterResult is empty for numbered writes. For an interlude it holds
// the stored receipt, including when an authorized retry recovers it.
type AppendChapterResult struct {
	Interlude *Interlude
}

func (request AppendChapterRequest) Validate() error {
	switch request.Kind {
	case "", ChapterNumbered:
		if request.Numbered != nil && request.Interlude == nil {
			return nil
		}
	case ChapterInterlude:
		if request.Numbered == nil && request.Interlude != nil && request.Interlude.Anchor != nil {
			return nil
		}
	}
	return ErrInvalidChapterAppend
}

// ChapterAppender is the required chapter write API for runtimes.
type ChapterAppender interface {
	AppendChapter(context.Context, AppendChapterRequest) (AppendChapterResult, error)
}
