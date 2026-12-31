package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/jobmetadata"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore"
	chapterartifact "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/artifact"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/core"
	sqliterowstore "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/storage"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/story"
)

type preparedCompletion struct {
	chapter    jobdb.Chapter
	staged     *chapterstore.StagedChapter
	schemaHash string
}

func (r *Runtime) prepareCompletionChapter(ctx context.Context, key jobdb.JobKey, row jobRow, req jobdb.CompleteExecutionRequest) (preparedCompletion, error) {
	if req.Chapter == nil {
		return preparedCompletion{}, fmt.Errorf("complete lease requires final chapter")
	}
	if !runtimecodec.ChapterIs(*req.Chapter, runtimecodec.ChapterTypeJobAttemptOutcome) {
		return preparedCompletion{}, fmt.Errorf("complete lease chapter must be %s", runtimecodec.ChapterTypeJobAttemptOutcome)
	}
	if req.Chapter.Ordinal < 0 {
		return preparedCompletion{}, fmt.Errorf("chapter ordinal must be >= 0")
	}
	result := preparedCompletion{chapter: *req.Chapter, schemaHash: jobmetadata.SchemaHashFromStoredMetadata(row.metadata)}
	ref := jobdb.ChapterRef{JobKey: key, Ordinal: req.Chapter.Ordinal}
	_, err := r.chapterStore.Chapter(chapterContext(ctx), storyKeyForJob(key), ref.Ordinal)
	exists := err == nil
	if err != nil && !errors.Is(err, core.ErrNotFound) {
		return preparedCompletion{}, err
	}
	var attached []chapterartifact.Artifact
	if !exists || len(req.ArtifactUploads) > 0 {
		result.chapter, attached, err = r.prepareChapterWrite(ctx, jobdb.PutChapterRequest{
			Ref: ref, Chapter: *req.Chapter, ArtifactUploads: req.ArtifactUploads,
		})
		if err != nil {
			return preparedCompletion{}, err
		}
	}
	if exists {
		return result, nil
	}
	if err := runtimecore.ValidateLastChapter(ctx, r, jobdb.JobSchemaKey{TenantId: key.TenantId, SchemaHash: result.schemaHash}, result.chapter); err != nil {
		return preparedCompletion{}, err
	}
	body, err := encodeChapter(result.chapter)
	if err != nil {
		return preparedCompletion{}, err
	}
	builder := story.NewChapter().WithOrdinal(ref.Ordinal).WithBytes(body)
	for _, artifact := range attached {
		builder.AddArtifact(artifact)
	}
	result.staged, err = r.chapterStore.StageChapter(chapterContext(ctx), storyKeyForJob(key), builder)
	return result, err
}

func (r *Runtime) publishCompletionChapter(ctx context.Context, tx *sql.Tx, key jobdb.JobKey, row jobRow, prepared preparedCompletion, now time.Time) (bool, error) {
	rows := sqliterowstore.InTransaction(tx)
	storyKey := storyKeyForJob(key)
	ctx = chapterContext(ctx)
	existing, err := r.chapterStore.ChapterWithRows(ctx, rows, storyKey, prepared.chapter.Ordinal)
	if err == nil {
		chapter, err := chapterFromStoryChapter(existing)
		if err != nil {
			return false, err
		}
		same, err := sameRuntimeChapter(chapter, prepared.chapter)
		if err != nil {
			return false, err
		}
		if !same {
			return false, fmt.Errorf("%w: chapter ordinal %d already exists with different contents", jobdb.ErrConflict, prepared.chapter.Ordinal)
		}
		return false, nil
	}
	if !errors.Is(err, core.ErrNotFound) {
		return false, err
	}
	if prepared.staged == nil || prepared.schemaHash != jobmetadata.SchemaHashFromStoredMetadata(row.metadata) {
		return false, jobdb.ErrConflict
	}
	meta, err := rows.GetStory(ctx, storage.StoryKey(storyKey))
	if err != nil {
		return false, err
	}
	if prepared.chapter.Ordinal != meta.LatestOrdinal+1 {
		return false, fmt.Errorf("%w: chapter ordinal %d is not appendable; expected %d", jobdb.ErrConflict, prepared.chapter.Ordinal, meta.LatestOrdinal+1)
	}
	if err := prepared.staged.Publish(ctx, rows, now); err != nil {
		if errors.Is(err, core.ErrConflict) {
			return false, fmt.Errorf("%w: chapter ordinal %d already exists or is not appendable", jobdb.ErrConflict, prepared.chapter.Ordinal)
		}
		return false, err
	}
	return true, nil
}
