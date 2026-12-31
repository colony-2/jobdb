package sqlite

import (
	"context"
	"errors"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/storage"
)

func (s *Store) EnsureInitialChapter(ctx context.Context, key storage.StoryKey, now time.Time, prepare func() (storage.ChapterRecord, error), match func(storage.ChapterRecord) error) error {
	if err := s.Health(ctx); err != nil {
		return err
	}
	tx, err := s.beginWrite(ctx)
	if err != nil {
		return err
	}
	defer rollback(tx)
	rows := InTransaction(tx.Tx)
	meta, err := rows.GetStoryIncludingDeleted(ctx, key)
	if err == nil {
		if meta.Deleted || meta.Finalized || meta.Link != nil || meta.ChapterCount == 0 {
			return storage.ErrStoryExists
		}
		record, err := rows.ReadChapter(ctx, key, 0)
		if err != nil {
			return err
		}
		return match(record)
	}
	if !errors.Is(err, storage.ErrStoryNotFound) {
		return err
	}
	if _, err = rows.CreateStory(ctx, key, now); err != nil {
		return err
	}
	record, err := prepare()
	if err != nil {
		return err
	}
	if _, err = rows.AppendChapter(ctx, record, now); err != nil {
		return err
	}
	return tx.Commit()
}
