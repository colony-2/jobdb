package runtimecore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/google/uuid"
)

const (
	MaxCommentArtifactBytes = 32 << 20
	MaxCommentArtifacts     = 32
)

// CommentGuard provides a single atomic scheduler/numbered-log/comment view.
// WithCommentView must check visibility and live task authority in that view,
// and serialize writes with terminal transitions and numbered publication.
// Callback errors must roll back the entire operation.
type CommentGuard interface {
	WithCommentView(context.Context, jobdb.CommentReadV2, bool, func(CommentView) error) error
}

type CommentState struct {
	Tail     int64 // -1 before chapter zero
	Through  int64
	Terminal bool
}

type CommentRange struct {
	After, Through, MinAnchor int64
	MaxAnchor                 *int64
	TaskOnly                  bool
	Limit                     int
}

type CommentFile struct {
	Descriptor jobdb.StoredArtifact
	Data       []byte
}

// CommentView is valid only inside the guard callback. Results may escape it
// and must not alias mutable backend data. Retry returns an empty ID on miss.
type CommentView interface {
	State() (CommentState, error)
	LastResultOrdinal() (*int64, error)
	Retry(key string) (comment jobdb.CommentV2, fingerprint string, err error)
	Append(comment jobdb.CommentV2, key, fingerprint string, files []CommentFile) error
	List(CommentRange) ([]jobdb.CommentV2, error)
	Get(id string, taskOnly bool) (jobdb.CommentV2, error)
	Open(id, name string) (jobdb.ArtifactReader, error)
	ListNumbered(start, through int64, limit int) ([]jobdb.Chapter, error)
}

type CommentService struct {
	Guard        CommentGuard
	Projects     jobdb.ProjectAdmission
	PayloadLimit int64
	Now          func() time.Time
}

func (s CommentService) view(ctx context.Context, read jobdb.CommentReadV2, write bool, action func(CommentView) error) error {
	if s.Guard == nil {
		return jobdb.ErrCommentsUnsupported
	}
	if read.JobKey.Validate() != nil {
		return jobdb.ErrInvalidComment
	}
	if task := read.Task; task != nil && (task.JobKey != read.JobKey || task.LeaseID == "" || task.WorkerID == "") {
		return jobdb.ErrExecutionLeaseLost
	}
	if read.Task == nil && !write {
		if err := jobdb.AuthorizeDependencyRead(ctx, read.JobKey); err != nil {
			return err
		}
	}
	return s.Guard.WithCommentView(ctx, read, write, action)
}

func (s CommentService) PostCommentV2(ctx context.Context, request jobdb.PostCommentV2Request) (jobdb.CommentV2, error) {
	if s.Guard == nil {
		return jobdb.CommentV2{}, jobdb.ErrCommentsUnsupported
	}
	if request.JobKey.Validate() != nil || request.Anchor < 0 || strings.TrimSpace(request.RetryKey) == "" || len(request.RetryKey) > 256 || !utf8.ValidString(request.RetryKey) || strings.ContainsRune(request.RetryKey, 0) {
		return jobdb.CommentV2{}, jobdb.ErrInvalidComment
	}
	namespace, err := jobdb.AuthorizeCommentWrite(ctx, request.JobKey)
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	if err := jobdb.AuthorizeDependencyRead(ctx, request.JobKey); err != nil {
		return jobdb.CommentV2{}, err
	}
	retryKey := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(namespace), namespace, request.RetryKey))))
	if err := jobdb.RequireProjectWrite(ctx, s.Projects, request.JobKey.TenantId); err != nil {
		return jobdb.CommentV2{}, err
	}
	if request.Audience == "" {
		request.Audience = jobdb.CommentHumanOnly
	}
	if request.Audience != jobdb.CommentHumanOnly && request.Audience != jobdb.CommentInformTask {
		return jobdb.CommentV2{}, jobdb.ErrInvalidComment
	}
	limit := s.PayloadLimit
	if limit == 0 {
		limit = 256 << 10
	}
	if int64(len(request.Payload)) > limit {
		return jobdb.CommentV2{}, fmt.Errorf("%w: payload exceeds %d bytes", jobdb.ErrInvalidComment, limit)
	}
	files, err := prepareCommentFiles(ctx, request.ArtifactUploads)
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	comment := jobdb.CommentV2{Anchor: request.Anchor, Audience: request.Audience, Payload: append([]byte{}, request.Payload...)}
	for _, file := range files {
		comment.Artifacts = append(comment.Artifacts, file.Descriptor)
	}
	raw, err := json.Marshal(comment)
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	fingerprint := fmt.Sprintf("%x", sha256.Sum256(raw))
	err = s.view(ctx, jobdb.CommentReadV2{JobKey: request.JobKey}, true, func(view CommentView) error {
		prior, digest, err := view.Retry(retryKey)
		if err != nil {
			return err
		}
		if prior.ID != "" {
			if digest != fingerprint {
				return jobdb.ErrCommentRetryConflict
			}
			comment = prior
			return nil
		}
		state, err := view.State()
		if err != nil {
			return err
		}
		switch {
		case state.Terminal:
			return jobdb.ErrCommentJobTerminal
		case state.Tail < 0:
			return jobdb.ErrCommentNotReady
		case state.Tail != request.Anchor:
			return jobdb.ErrCommentStaleAnchor
		}
		comment.ID = uuid.NewString()
		comment.Sequence = state.Through + 1
		comment.RecordedAt = nowFunc(s.Now)()
		return view.Append(comment, retryKey, fingerprint, files)
	})
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	return comment, nil
}

func prepareCommentFiles(ctx context.Context, uploads []jobdb.ArtifactUpload) ([]CommentFile, error) {
	if len(uploads) > MaxCommentArtifacts {
		return nil, jobdb.ErrInvalidComment
	}
	files := make([]CommentFile, 0, len(uploads))
	seen := make(map[string]bool, len(uploads))
	var total int64
	for _, upload := range uploads {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !validAppendArtifactName(upload.Name) || len(upload.Name) > 255 || seen[upload.Name] || upload.Open == nil || upload.Size < 0 || upload.Size > MaxCommentArtifactBytes-total {
			return nil, fmt.Errorf("%w: invalid attachment names, count, or declared size", jobdb.ErrInvalidComment)
		}
		seen[upload.Name] = true
		reader, err := upload.Open()
		if err != nil {
			return nil, fmt.Errorf("%w: open attachment: %v", jobdb.ErrInvalidComment, err)
		}
		if reader == nil {
			return nil, jobdb.ErrInvalidComment
		}
		data, err := io.ReadAll(io.LimitReader(reader, upload.Size+1))
		closeErr := reader.Close()
		if err != nil || closeErr != nil || int64(len(data)) != upload.Size {
			return nil, fmt.Errorf("%w: attachment unreadable or size mismatch", jobdb.ErrInvalidComment)
		}
		total += upload.Size
		digest := sha256.Sum256(data)
		files = append(files, CommentFile{Descriptor: jobdb.StoredArtifact{Name: upload.Name, Size: upload.Size, Digest: hex.EncodeToString(digest[:])}, Data: data})
	}
	sort.Slice(files, func(left, right int) bool { return files[left].Descriptor.Name < files[right].Descriptor.Name })
	return files, nil
}

func (s CommentService) ListCommentsV2(ctx context.Context, request jobdb.ListCommentsV2Request) (jobdb.CommentPageV2, error) {
	return s.list(ctx, request, 0)
}

func (s CommentService) list(ctx context.Context, request jobdb.ListCommentsV2Request, minAnchor int64) (jobdb.CommentPageV2, error) {
	var page jobdb.CommentPageV2
	if request.After < 0 || request.Limit < 0 || request.Limit > 100 || request.Through != nil && *request.Through < 0 {
		return page, jobdb.ErrInvalidComment
	}
	limit := request.Limit
	if limit == 0 {
		limit = 100
	}
	err := s.view(ctx, request.CommentReadV2, false, func(view CommentView) error {
		state, err := view.State()
		if err != nil {
			return err
		}
		page.Through = state.Through
		if request.Through != nil {
			if *request.Through > state.Through {
				return jobdb.ErrInvalidComment
			}
			page.Through = *request.Through
		}
		page.Comments, err = view.List(CommentRange{After: request.After, Through: page.Through, MinAnchor: minAnchor, TaskOnly: request.Task != nil, Limit: limit + 1})
		if request.Task != nil {
			for _, item := range page.Comments {
				if item.Audience != jobdb.CommentInformTask {
					return fmt.Errorf("comment provider returned an unauthorized audience")
				}
			}
		}
		if len(page.Comments) > limit {
			page.Comments = page.Comments[:limit]
			next := page.Comments[limit-1].Sequence
			page.NextAfter = &next
		}
		if page.Comments == nil {
			page.Comments = []jobdb.CommentV2{}
		}
		return err
	})
	if err != nil {
		return jobdb.CommentPageV2{}, err
	}
	return page, nil
}

func (s CommentService) CommentStartupV2(ctx context.Context, task jobdb.CommentTaskAccess) (jobdb.CommentStartupV2, error) {
	var snapshot jobdb.CommentStartupV2
	err := s.view(ctx, jobdb.CommentReadV2{JobKey: task.JobKey, Task: &task}, false, func(view CommentView) error {
		state, err := view.State()
		if err != nil {
			return err
		}
		snapshot.Through = state.Through
		snapshot.LastResultOrdinal, err = view.LastResultOrdinal()
		return err
	})
	if err != nil {
		return jobdb.CommentStartupV2{}, err
	}
	return snapshot, nil
}

func (s CommentService) ListStartupCommentsV2(ctx context.Context, task jobdb.CommentTaskAccess, snapshot jobdb.CommentStartupV2, after int64, limit int) (jobdb.CommentPageV2, error) {
	var minAnchor int64
	if snapshot.LastResultOrdinal != nil {
		minAnchor = *snapshot.LastResultOrdinal
	}
	if minAnchor < 0 {
		return jobdb.CommentPageV2{}, jobdb.ErrInvalidComment
	}
	return s.list(ctx, jobdb.ListCommentsV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: task.JobKey, Task: &task}, After: after, Through: &snapshot.Through, Limit: limit}, minAnchor)
}

func (s CommentService) GetCommentV2(ctx context.Context, request jobdb.GetCommentV2Request) (comment jobdb.CommentV2, err error) {
	if _, err := uuid.Parse(request.ID); err != nil {
		return comment, jobdb.ErrCommentNotFound
	}
	err = s.view(ctx, request.CommentReadV2, false, func(view CommentView) error {
		comment, err = view.Get(request.ID, request.Task != nil)
		if err == nil && request.Task != nil && comment.Audience != jobdb.CommentInformTask {
			return jobdb.ErrCommentNotFound
		}
		return err
	})
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	return comment, nil
}

func (s CommentService) OpenCommentArtifactV2(ctx context.Context, request jobdb.OpenCommentArtifactV2Request) (artifact jobdb.ArtifactReader, err error) {
	if _, err := uuid.Parse(request.ID); err != nil || !validAppendArtifactName(request.Name) {
		return nil, jobdb.ErrCommentNotFound
	}
	err = s.view(ctx, request.CommentReadV2, false, func(view CommentView) error {
		comment, err := view.Get(request.ID, request.Task != nil)
		if err != nil {
			return err
		}
		if request.Task != nil && comment.Audience != jobdb.CommentInformTask {
			return jobdb.ErrCommentNotFound
		}
		var openErr error
		artifact, openErr = view.Open(request.ID, request.Name)
		return openErr
	})
	if err != nil {
		return nil, err
	}
	return artifact, nil
}

func (s CommentService) ListMixedChaptersV2(ctx context.Context, request jobdb.ListMixedChaptersV2Request) (jobdb.MixedChapterPageV2, error) {
	var page jobdb.MixedChapterPageV2
	if request.StartOrdinal < 0 || request.Limit < 0 || request.Limit > 100 || request.After != nil && (request.Snapshot == nil || request.After.Ordinal < request.StartOrdinal || request.After.Position < 0) {
		return page, jobdb.ErrInvalidComment
	}
	limit := request.Limit
	if limit == 0 {
		limit = 100
	}
	err := s.view(ctx, jobdb.CommentReadV2{JobKey: request.JobKey}, false, func(view CommentView) error {
		state, err := view.State()
		if err != nil {
			return err
		}
		page.Snapshot = jobdb.MixedChapterSnapshotV2{ThroughOrdinal: state.Tail, ThroughSequence: state.Through}
		if supplied := request.Snapshot; supplied != nil {
			if supplied.ThroughOrdinal < -1 || supplied.ThroughOrdinal > state.Tail || supplied.ThroughSequence < 0 || supplied.ThroughSequence > state.Through {
				return jobdb.ErrInvalidComment
			}
			page.Snapshot = *supplied
		}
		page.Items = []jobdb.MixedChapterV2{}
		start, commentStart, after := request.StartOrdinal, request.StartOrdinal, int64(0)
		if cursor := request.After; cursor != nil {
			if cursor.Ordinal > page.Snapshot.ThroughOrdinal || cursor.Position > page.Snapshot.ThroughSequence || cursor.Ordinal == int64(1<<63-1) {
				return jobdb.ErrInvalidComment
			}
			start, commentStart, after = cursor.Ordinal+1, cursor.Ordinal, cursor.Position
		}
		chapters, err := view.ListNumbered(start, page.Snapshot.ThroughOrdinal, limit+1)
		if err != nil {
			return err
		}
		comments, err := view.List(CommentRange{After: after, Through: page.Snapshot.ThroughSequence, MinAnchor: commentStart, MaxAnchor: &page.Snapshot.ThroughOrdinal, Limit: limit + 1})
		if err != nil {
			return err
		}
		for _, chapter := range chapters {
			page.Items = append(page.Items, jobdb.MixedChapterV2{ChapterPositionV2: jobdb.ChapterPositionV2{Ordinal: chapter.Ordinal}, Chapter: &chapter})
		}
		for _, comment := range comments {
			page.Items = append(page.Items, jobdb.MixedChapterV2{ChapterPositionV2: jobdb.ChapterPositionV2{Ordinal: comment.Anchor, Position: comment.Sequence}, Interlude: &comment})
		}
		sort.Slice(page.Items, func(i, j int) bool {
			left, right := page.Items[i], page.Items[j]
			if left.Ordinal != right.Ordinal {
				return left.Ordinal < right.Ordinal
			}
			return left.Position < right.Position
		})
		if len(page.Items) > limit {
			page.Items = page.Items[:limit]
			cursor := page.Items[limit-1].ChapterPositionV2
			page.Next = &cursor
		}
		return nil
	})
	if err != nil {
		return jobdb.MixedChapterPageV2{}, err
	}
	return page, nil
}

// IsCommentTaskResult classifies durable task outcomes, not interruptions or
// control records. Providers iterate in descending numbered commit order.
func IsCommentTaskResult(chapter jobdb.Chapter) (bool, error) {
	switch body := chapter.Body.(type) {
	case jobdb.TaskAttemptOutcomeChapter, *jobdb.TaskAttemptOutcomeChapter:
		return true, nil
	case jobdb.ExecutionChapter:
		record, err := jobdb.DecodeExecutionRecord(body.Record)
		return record.Kind == "result" && taskAttemptIdentity.MatchString(record.ID), err
	case *jobdb.ExecutionChapter:
		return IsCommentTaskResult(jobdb.Chapter{Body: *body})
	default:
		return false, nil
	}
}

var taskAttemptIdentity = regexp.MustCompile(`/task:"(?:[^"\\]|\\.)*"#[1-9][0-9]*/attempt:[1-9][0-9]*$`)

type commentFileReader struct{ file CommentFile }

func (r commentFileReader) Name() string { return r.file.Descriptor.Name }
func (r commentFileReader) Size() int64  { return r.file.Descriptor.Size }
func (r commentFileReader) Open() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(r.file.Data)), nil
}

func (file CommentFile) Reader() jobdb.ArtifactReader { return commentFileReader{file: file} }
