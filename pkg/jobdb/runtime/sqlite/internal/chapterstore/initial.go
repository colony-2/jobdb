package chapterstore

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/storage"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/story"
)

type initialChapterEnsurer interface {
	EnsureInitialChapter(context.Context, storage.StoryKey, time.Time, func() (storage.ChapterRecord, error), func(storage.ChapterRecord) error) error
}

type initialArtifact struct {
	Name, ContentType, SHA256 string
}

func initialDigest(body []byte, artifacts []initialArtifact) string {
	raw, _ := json.Marshal(struct {
		Version   int
		Body      []byte
		Artifacts []initialArtifact
	}{1, body, artifacts})
	return sha256Hex(raw)
}

// InitialChapterIdentity captures artifact identities without storage-generated IDs.
// The returned function can hash the body after the scheduler pins its defaults.
func InitialChapterIdentity(ctx context.Context, chapter story.Chapter) (func([]byte) string, error) {
	artifacts := make([]initialArtifact, 0, len(chapter.Artifacts()))
	for _, art := range chapter.Artifacts() {
		digest, err := art.Sha256(ctx)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, initialArtifact{strings.TrimSpace(art.Name()), fallback(art.ContentType(), "application/octet-stream"), digest})
	}
	return func(body []byte) string { return initialDigest(body, artifacts) }, nil
}

// EnsureInitialChapter writes the story and chapter in one commit, or matches
// an existing bound chapter. A successful new commit needs no read-back.
func (s *Store) EnsureInitialChapter(ctx context.Context, key story.Key, chapter story.Chapter, expected string) error {
	if err := s.validateKey(key); err != nil {
		return err
	}
	rows, ok := s.rows.(initialChapterEnsurer)
	if !ok {
		return fmt.Errorf("chapterstore: atomic initial chapter write unavailable")
	}
	match := func(record storage.ChapterRecord) error {
		artifacts := make([]initialArtifact, 0, len(record.Artifacts))
		for _, art := range record.Artifacts {
			artifacts = append(artifacts, initialArtifact{art.Name, art.ContentType, art.Sha256})
		}
		if initialDigest(record.Body, artifacts) != expected {
			return storage.ErrStoryExists
		}
		return nil
	}
	return translateRowError(rows.EnsureInitialChapter(ctx, storageKey(key), time.Now().UTC(), func() (storage.ChapterRecord, error) {
		record, err := s.chapterRecordFromStoryChapter(ctx, key, 0, chapter)
		if err == nil {
			err = match(record)
		}
		return record, err
	}, match))
}
