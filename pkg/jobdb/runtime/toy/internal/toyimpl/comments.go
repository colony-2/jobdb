package toyimpl

import (
	"context"
	"slices"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

type commentOperations = runtimecore.ChapterService
type commentGuard struct{ runtime *Runtime }

var _ jobdb.InterludeReader = (*Runtime)(nil)

type storedComment struct {
	comment          jobdb.Interlude
	key, fingerprint string
	files            []runtimecore.InterludeFile
}

type commentView struct {
	record   *jobRecord
	chapters map[int64]jobdb.Chapter
}

func (guard commentGuard) WithChapterView(ctx context.Context, request jobdb.InterludeRead, write bool, action func(runtimecore.ChapterView) error) error {
	engine := guard.runtime.engine
	engine.mu.Lock()
	defer engine.mu.Unlock()
	record := engine.jobRecords[request.JobKey]
	if record == nil {
		return jobdb.ErrJobNotFound
	}
	record.mu.Lock()
	defer record.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if task := request.Task; task != nil && (!record.leased || record.leaseID != task.LeaseID || record.leaseWorkerID != task.WorkerID || !record.leaseExpiresAt.After(guard.runtime.now()) || record.cancelled || record.archived != nil) {
		return jobdb.ErrExecutionLeaseLost
	}
	prior := record.comments
	if err := action(commentView{record: record, chapters: engine.runtimeChapters[request.JobKey]}); err != nil {
		record.comments = prior
		return err
	}
	return nil
}

func (view commentView) State() (runtimecore.InterludeState, error) {
	state := runtimecore.InterludeState{Tail: -1, Terminal: view.record.archived != nil || view.record.cancelled || view.record.recordKind.IsTerminalRecord(), Through: int64(len(view.record.comments))}
	for ordinal := range view.chapters {
		state.Tail = max(state.Tail, ordinal)
	}
	return state, nil
}

func (view commentView) LastResultOrdinal() (*int64, error) {
	state, _ := view.State()
	for ordinal := state.Tail; ordinal >= 0; ordinal-- {
		yes, err := runtimecore.IsInterludeTaskResult(view.chapters[ordinal])
		if err != nil {
			return nil, err
		}
		if yes {
			return &ordinal, nil
		}
	}
	return nil, nil
}

func cloneComment(item jobdb.Interlude) jobdb.Interlude {
	item.Payload = slices.Clone(item.Payload)
	item.Artifacts = slices.Clone(item.Artifacts)
	return item
}

func (view commentView) Retry(key string) (jobdb.Interlude, string, error) {
	for _, row := range view.record.comments {
		if row.key == key {
			return cloneComment(row.comment), row.fingerprint, nil
		}
	}
	return jobdb.Interlude{}, "", nil
}

func (view commentView) Append(comment jobdb.Interlude, key, fingerprint string, files []runtimecore.InterludeFile) error {
	view.record.comments = append(view.record.comments, storedComment{comment: cloneComment(comment), key: key, fingerprint: fingerprint, files: files})
	return nil
}

func (view commentView) List(selection runtimecore.InterludeRange) ([]jobdb.Interlude, error) {
	var result []jobdb.Interlude
	for index := selection.After; index < selection.Through; index++ {
		item := view.record.comments[index].comment
		if item.Anchor >= selection.MinAnchor && (selection.MaxAnchor == nil || item.Anchor <= *selection.MaxAnchor) && (!selection.TaskOnly || item.Audience == jobdb.InterludeInformTask) {
			result = append(result, cloneComment(item))
			if len(result) == selection.Limit {
				break
			}
		}
	}
	return result, nil
}

func (view commentView) Get(id string, taskOnly bool) (jobdb.Interlude, error) {
	for _, row := range view.record.comments {
		if row.comment.ID == id && (!taskOnly || row.comment.Audience == jobdb.InterludeInformTask) {
			return cloneComment(row.comment), nil
		}
	}
	return jobdb.Interlude{}, jobdb.ErrInterludeNotFound
}

func (view commentView) Open(id, name string) (jobdb.ArtifactReader, error) {
	for _, row := range view.record.comments {
		if row.comment.ID != id {
			continue
		}
		for _, file := range row.files {
			if file.Descriptor.Name == name {
				return file.Reader(), nil
			}
		}
	}
	return nil, jobdb.ErrInterludeNotFound
}

func (view commentView) ListNumbered(start, through int64, limit int) ([]jobdb.Chapter, error) {
	var result []jobdb.Chapter
	for ordinal := start; ordinal <= through && len(result) < limit; ordinal++ {
		if chapter, ok := view.chapters[ordinal]; ok {
			result = append(result, cloneChapter(chapter))
		}
		if ordinal == through {
			break
		}
	}
	return result, nil
}
