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
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
	"github.com/google/uuid"
)

const (
	MaxInterludeArtifactBytes = 32 << 20
	MaxInterludeArtifacts     = 32
)

// ChapterViewProvider provides a single atomic scheduler/numbered-log/comment view.
// WithChapterView must check visibility and live task authority in that view,
// and serialize writes with terminal transitions and numbered publication.
// Callback errors must roll back the entire operation.
type ChapterViewProvider interface {
	WithChapterView(context.Context, jobdb.InterludeRead, bool, func(ChapterView) error) error
}

type InterludeState struct {
	Tail     int64 // -1 before chapter zero
	Through  int64
	Terminal bool
}

type InterludeRange struct {
	After, Through, MinAnchor int64
	MaxAnchor                 *int64
	TaskOnly                  bool
	Limit                     int
}

type InterludeFile struct {
	Descriptor jobdb.StoredArtifact
	Data       []byte
}

// ChapterView is valid only inside the guard callback. Results may escape it
// and must not alias mutable backend data. Retry returns an empty ID on miss.
type ChapterView interface {
	State() (InterludeState, error)
	LastResultOrdinal() (*int64, error)
	Retry(key string) (comment jobdb.Interlude, fingerprint string, err error)
	Append(comment jobdb.Interlude, key, fingerprint string, files []InterludeFile) error
	List(InterludeRange) ([]jobdb.Interlude, error)
	Get(id string, taskOnly bool) (jobdb.Interlude, error)
	Open(id, name string) (jobdb.ArtifactReader, error)
	ListNumbered(start, through int64, limit int) ([]jobdb.Chapter, error)
}

type ChapterService struct {
	Numbered     func(context.Context, jobdb.PutChapterRequest) error
	Guard        ChapterViewProvider
	Projects     jobdb.ProjectAdmission
	PayloadLimit int64
	Now          func() time.Time
}

func (s ChapterService) view(ctx context.Context, read jobdb.InterludeRead, write bool, action func(ChapterView) error) error {
	if s.Guard == nil {
		return jobdb.ErrInterludeReadsUnsupported
	}
	if read.JobKey.Validate() != nil {
		return jobdb.ErrInvalidInterlude
	}
	if task := read.Task; task != nil && (task.JobKey != read.JobKey || task.LeaseID == "" || task.WorkerID == "") {
		return jobdb.ErrExecutionLeaseLost
	}
	if read.Task == nil && !write {
		if err := jobdb.AuthorizeDependencyRead(ctx, read.JobKey); err != nil {
			return err
		}
	}
	return s.Guard.WithChapterView(ctx, read, write, action)
}

func (s ChapterService) appendInterlude(ctx context.Context, request jobdb.AppendInterludeRequest) (jobdb.Interlude, error) {
	if s.Guard == nil {
		return jobdb.Interlude{}, jobdb.ErrInterludeReadsUnsupported
	}
	if request.JobKey.Validate() != nil || request.Anchor == nil || *request.Anchor < 0 || strings.TrimSpace(request.RetryKey) == "" || len(request.RetryKey) > 256 || !utf8.ValidString(request.RetryKey) || strings.ContainsRune(request.RetryKey, 0) {
		return jobdb.Interlude{}, jobdb.ErrInvalidInterlude
	}
	if _, ok := leaseauth.ClaimsFromContext(ctx); ok {
		return jobdb.Interlude{}, jobdb.ErrLeasePermissionDenied
	}
	namespace, err := jobdb.AuthorizeInterludeWrite(ctx, request.JobKey)
	if err != nil {
		return jobdb.Interlude{}, err
	}
	if err := jobdb.AuthorizeDependencyRead(ctx, request.JobKey); err != nil {
		return jobdb.Interlude{}, err
	}
	retryKey := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(namespace), namespace, request.RetryKey))))
	if err := jobdb.RequireProjectWrite(ctx, s.Projects, request.JobKey.TenantId); err != nil {
		return jobdb.Interlude{}, err
	}
	if request.Audience == "" {
		request.Audience = jobdb.InterludeHumanOnly
	}
	if request.Audience != jobdb.InterludeHumanOnly && request.Audience != jobdb.InterludeInformTask {
		return jobdb.Interlude{}, jobdb.ErrInvalidInterlude
	}
	if err := validateInterludePayload(request.Payload, s.PayloadLimit); err != nil {
		return jobdb.Interlude{}, err
	}
	files, err := prepareCommentFiles(ctx, request.ArtifactUploads)
	if err != nil {
		return jobdb.Interlude{}, err
	}
	comment := jobdb.Interlude{Anchor: *request.Anchor, Audience: request.Audience, Payload: append([]byte{}, request.Payload...)}
	for _, file := range files {
		comment.Artifacts = append(comment.Artifacts, file.Descriptor)
	}
	raw, err := json.Marshal(comment)
	if err != nil {
		return jobdb.Interlude{}, err
	}
	fingerprint := fmt.Sprintf("%x", sha256.Sum256(raw))
	err = s.view(ctx, jobdb.InterludeRead{JobKey: request.JobKey}, true, func(view ChapterView) error {
		prior, digest, err := view.Retry(retryKey)
		if err != nil {
			return err
		}
		if prior.ID != "" {
			if digest != fingerprint {
				return jobdb.ErrInterludeRetryConflict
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
			return jobdb.ErrInterludeJobTerminal
		case state.Tail < 0:
			return jobdb.ErrInterludeNotReady
		case state.Tail != *request.Anchor:
			return jobdb.ErrInterludeStaleAnchor
		}
		comment.ID = uuid.NewString()
		comment.Sequence = state.Through + 1
		comment.RecordedAt = nowFunc(s.Now)()
		return view.Append(comment, retryKey, fingerprint, files)
	})
	if err != nil {
		return jobdb.Interlude{}, err
	}
	return comment, nil
}

func validateInterludePayload(payload []byte, limit int64) error {
	if limit == 0 {
		limit = jobdb.DefaultMaxChapterApplicationPayloadBytes
	}
	if int64(len(payload)) > limit {
		return fmt.Errorf("%w: payload exceeds %d bytes", jobdb.ErrInvalidInterlude, limit)
	}
	return nil
}

func prepareCommentFiles(ctx context.Context, uploads []jobdb.ArtifactUpload) ([]InterludeFile, error) {
	if len(uploads) > MaxInterludeArtifacts {
		return nil, jobdb.ErrInvalidInterlude
	}
	files := make([]InterludeFile, 0, len(uploads))
	seen := make(map[string]bool, len(uploads))
	var total int64
	for _, upload := range uploads {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !validAppendArtifactName(upload.Name) || len(upload.Name) > 255 || seen[upload.Name] || upload.Open == nil || upload.Size < 0 || upload.Size > MaxInterludeArtifactBytes-total {
			return nil, fmt.Errorf("%w: invalid attachment names, count, or declared size", jobdb.ErrInvalidInterlude)
		}
		seen[upload.Name] = true
		reader, err := upload.Open()
		if err != nil {
			return nil, fmt.Errorf("%w: open attachment: %v", jobdb.ErrInvalidInterlude, err)
		}
		if reader == nil {
			return nil, jobdb.ErrInvalidInterlude
		}
		data, err := io.ReadAll(io.LimitReader(reader, upload.Size+1))
		closeErr := reader.Close()
		if err != nil || closeErr != nil || int64(len(data)) != upload.Size {
			return nil, fmt.Errorf("%w: attachment unreadable or size mismatch", jobdb.ErrInvalidInterlude)
		}
		total += upload.Size
		digest := sha256.Sum256(data)
		files = append(files, InterludeFile{Descriptor: jobdb.StoredArtifact{Name: upload.Name, Size: upload.Size, Digest: hex.EncodeToString(digest[:])}, Data: data})
	}
	sort.Slice(files, func(left, right int) bool { return files[left].Descriptor.Name < files[right].Descriptor.Name })
	return files, nil
}

func (s ChapterService) ListInterludes(ctx context.Context, request jobdb.ListInterludesRequest) (jobdb.InterludePage, error) {
	return s.list(ctx, request, 0)
}

func (s ChapterService) list(ctx context.Context, request jobdb.ListInterludesRequest, minAnchor int64) (jobdb.InterludePage, error) {
	var page jobdb.InterludePage
	if request.After < 0 || request.Limit < 0 || request.Limit > 100 || request.Through != nil && *request.Through < 0 {
		return page, jobdb.ErrInvalidInterlude
	}
	limit := request.Limit
	if limit == 0 {
		limit = 100
	}
	err := s.view(ctx, request.InterludeRead, false, func(view ChapterView) error {
		state, err := view.State()
		if err != nil {
			return err
		}
		page.Through = state.Through
		if request.Through != nil {
			if *request.Through > state.Through {
				return jobdb.ErrInvalidInterlude
			}
			page.Through = *request.Through
		}
		page.Comments, err = view.List(InterludeRange{After: request.After, Through: page.Through, MinAnchor: minAnchor, TaskOnly: request.Task != nil, Limit: limit + 1})
		if request.Task != nil {
			for _, item := range page.Comments {
				if item.Audience != jobdb.InterludeInformTask {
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
			page.Comments = []jobdb.Interlude{}
		}
		return err
	})
	if err != nil {
		return jobdb.InterludePage{}, err
	}
	return page, nil
}

func (s ChapterService) InterludeStartup(ctx context.Context, task jobdb.InterludeTaskAccess) (jobdb.InterludeStartup, error) {
	var snapshot jobdb.InterludeStartup
	err := s.view(ctx, jobdb.InterludeRead{JobKey: task.JobKey, Task: &task}, false, func(view ChapterView) error {
		state, err := view.State()
		if err != nil {
			return err
		}
		snapshot.Through = state.Through
		snapshot.LastResultOrdinal, err = view.LastResultOrdinal()
		return err
	})
	if err != nil {
		return jobdb.InterludeStartup{}, err
	}
	return snapshot, nil
}

func (s ChapterService) ListStartupInterludes(ctx context.Context, task jobdb.InterludeTaskAccess, snapshot jobdb.InterludeStartup, after int64, limit int) (jobdb.InterludePage, error) {
	var minAnchor int64
	if snapshot.LastResultOrdinal != nil {
		minAnchor = *snapshot.LastResultOrdinal
	}
	if minAnchor < 0 {
		return jobdb.InterludePage{}, jobdb.ErrInvalidInterlude
	}
	return s.list(ctx, jobdb.ListInterludesRequest{InterludeRead: jobdb.InterludeRead{JobKey: task.JobKey, Task: &task}, After: after, Through: &snapshot.Through, Limit: limit}, minAnchor)
}

func (s ChapterService) GetInterlude(ctx context.Context, request jobdb.GetInterludeRequest) (comment jobdb.Interlude, err error) {
	if _, err := uuid.Parse(request.ID); err != nil {
		return comment, jobdb.ErrInterludeNotFound
	}
	err = s.view(ctx, request.InterludeRead, false, func(view ChapterView) error {
		comment, err = view.Get(request.ID, request.Task != nil)
		if err == nil && request.Task != nil && comment.Audience != jobdb.InterludeInformTask {
			return jobdb.ErrInterludeNotFound
		}
		return err
	})
	if err != nil {
		return jobdb.Interlude{}, err
	}
	return comment, nil
}

func (s ChapterService) OpenInterludeArtifact(ctx context.Context, request jobdb.OpenInterludeArtifactRequest) (artifact jobdb.ArtifactReader, err error) {
	if _, err := uuid.Parse(request.ID); err != nil || !validAppendArtifactName(request.Name) {
		return nil, jobdb.ErrInterludeNotFound
	}
	err = s.view(ctx, request.InterludeRead, false, func(view ChapterView) error {
		comment, err := view.Get(request.ID, request.Task != nil)
		if err != nil {
			return err
		}
		if request.Task != nil && comment.Audience != jobdb.InterludeInformTask {
			return jobdb.ErrInterludeNotFound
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

func (s ChapterService) ListMixedChaptersV2(ctx context.Context, request jobdb.ListMixedChaptersV2Request) (jobdb.MixedChapterPageV2, error) {
	var page jobdb.MixedChapterPageV2
	if request.StartOrdinal < 0 || request.Limit < 0 || request.Limit > 100 || request.After != nil && (request.Snapshot == nil || request.After.Ordinal < request.StartOrdinal || request.After.Position < 0) {
		return page, jobdb.ErrInvalidInterlude
	}
	limit := request.Limit
	if limit == 0 {
		limit = 100
	}
	err := s.view(ctx, jobdb.InterludeRead{JobKey: request.JobKey}, false, func(view ChapterView) error {
		state, err := view.State()
		if err != nil {
			return err
		}
		page.Snapshot = jobdb.MixedChapterSnapshotV2{ThroughOrdinal: state.Tail, ThroughSequence: state.Through}
		if supplied := request.Snapshot; supplied != nil {
			if supplied.ThroughOrdinal < -1 || supplied.ThroughOrdinal > state.Tail || supplied.ThroughSequence < 0 || supplied.ThroughSequence > state.Through {
				return jobdb.ErrInvalidInterlude
			}
			page.Snapshot = *supplied
		}
		page.Items = []jobdb.MixedChapterV2{}
		start, commentStart, after := request.StartOrdinal, request.StartOrdinal, int64(0)
		if cursor := request.After; cursor != nil {
			if cursor.Ordinal > page.Snapshot.ThroughOrdinal || cursor.Position > page.Snapshot.ThroughSequence || cursor.Ordinal == int64(1<<63-1) {
				return jobdb.ErrInvalidInterlude
			}
			start, commentStart, after = cursor.Ordinal+1, cursor.Ordinal, cursor.Position
		}
		chapters, err := view.ListNumbered(start, page.Snapshot.ThroughOrdinal, limit+1)
		if err != nil {
			return err
		}
		comments, err := view.List(InterludeRange{After: after, Through: page.Snapshot.ThroughSequence, MinAnchor: commentStart, MaxAnchor: &page.Snapshot.ThroughOrdinal, Limit: limit + 1})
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

// IsInterludeTaskResult classifies durable task outcomes, not interruptions or
// control records. Providers iterate in descending numbered commit order.
func IsInterludeTaskResult(chapter jobdb.Chapter) (bool, error) {
	switch body := chapter.Body.(type) {
	case jobdb.TaskAttemptOutcomeChapter, *jobdb.TaskAttemptOutcomeChapter:
		return true, nil
	case jobdb.ExecutionChapter:
		record, err := jobdb.DecodeExecutionRecord(body.Record)
		return record.Kind == "result" && taskAttemptIdentity.MatchString(record.ID), err
	case *jobdb.ExecutionChapter:
		return IsInterludeTaskResult(jobdb.Chapter{Body: *body})
	default:
		return false, nil
	}
}

var taskAttemptIdentity = regexp.MustCompile(`/task:"(?:[^"\\]|\\.)*"#[1-9][0-9]*/attempt:[1-9][0-9]*$`)

type commentFileReader struct{ file InterludeFile }

func (r commentFileReader) Name() string { return r.file.Descriptor.Name }
func (r commentFileReader) Size() int64  { return r.file.Descriptor.Size }
func (r commentFileReader) Open() (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(r.file.Data)), nil
}

func (file InterludeFile) Reader() jobdb.ArtifactReader { return commentFileReader{file: file} }

// AppendChapter dispatches the typed append on a provider's numbered writer
// or its atomic interlude view. A provider supplies both for workflow use.
func (s ChapterService) AppendChapter(ctx context.Context, request jobdb.AppendChapterRequest) (jobdb.AppendChapterResult, error) {
	if err := request.Validate(); err != nil {
		return jobdb.AppendChapterResult{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if request.Numbered != nil {
		if s.Numbered == nil {
			return jobdb.AppendChapterResult{}, fmt.Errorf("numbered chapter writer is required")
		}
		return jobdb.AppendChapterResult{}, s.Numbered(ctx, *request.Numbered)
	}
	receipt, err := s.appendInterlude(ctx, *request.Interlude)
	if err != nil {
		return jobdb.AppendChapterResult{}, err
	}
	return jobdb.AppendChapterResult{Interlude: &receipt}, nil
}
