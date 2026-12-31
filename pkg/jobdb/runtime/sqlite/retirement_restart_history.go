package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"io"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore"
	chapterrows "github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/sqlite"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/chapterstore/storage"
)

func resolveRetirementRestartFork(ctx context.Context, tx *sql.Tx, request jobdb.SubmitRestartJob) (fork int64, witnessed bool, err error) {
	rows := retainedRestartRows{chapterrows.InTransaction(tx)}
	source := storage.StoryKey{AnthologyID: request.PriorJobKey.TenantId, StoryID: request.PriorJobKey.JobId}
	if _, err := rows.GetStory(ctx, source); err != nil {
		if errors.Is(err, storage.ErrStoryNotFound) {
			return 0, false, nil
		}
		return 0, false, err
	}
	store, err := chapterstore.New(rows, restartHistoryNoBlobs{}, chapterstore.Config{})
	if err != nil {
		return 0, false, err
	}
	resolved, _, err := runtimecore.ResolveExecutionRestart(ctx, retirementRestartHistory{store}, request)
	return resolved.LastStepToKeep, true, err
}

type retainedRestartRows struct{ *chapterrows.Store }

func (rows retainedRestartRows) GetStory(ctx context.Context, key storage.StoryKey) (storage.StoryRecord, error) {
	return rows.GetStoryIncludingDeleted(ctx, key)
}

type retirementRestartHistory struct{ store *chapterstore.Store }

func (history retirementRestartHistory) ListChapters(ctx context.Context, req jobdb.ListChaptersRequest) ([]jobdb.Chapter, error) {
	story, err := history.store.Story(ctx, storyKeyForJob(req.JobKey))
	if err != nil {
		return nil, err
	}
	var chapters []jobdb.Chapter
	for ordinal := req.StartOrdinal; ordinal <= story.State().LatestOrdinal && (req.EndOrdinal == nil || ordinal <= *req.EndOrdinal); ordinal++ {
		chapter, err := history.GetChapter(ctx, jobdb.ChapterRef{JobKey: req.JobKey, Ordinal: ordinal})
		if err != nil {
			return nil, err
		}
		chapters = append(chapters, chapter)
	}
	return chapters, nil
}

func (history retirementRestartHistory) GetChapter(ctx context.Context, ref jobdb.ChapterRef) (jobdb.Chapter, error) {
	chapter, err := history.store.Chapter(ctx, storyKeyForJob(ref.JobKey), ref.Ordinal)
	if err != nil {
		return jobdb.Chapter{}, err
	}
	return runtimecore.DecodeChapter(runtimecore.EncodedChapter{Ordinal: chapter.Ordinal(), Payload: chapter.Body()})
}

type restartHistoryNoBlobs struct{}

var errRestartHistoryBlobs = errors.New("restart history does not access artifact blobs")

func (restartHistoryNoBlobs) Save(context.Context, io.Reader) (string, error) {
	return "", errRestartHistoryBlobs
}

func (restartHistoryNoBlobs) Open(string) (io.ReadCloser, error) { return nil, errRestartHistoryBlobs }
func (restartHistoryNoBlobs) Delete(string) error                { return errRestartHistoryBlobs }
