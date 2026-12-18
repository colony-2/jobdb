package jobdb

import (
	"context"
	"errors"
	"time"
)

var (
	ErrCommentsUnsupported  = errors.New("job comments are unsupported")
	ErrInvalidComment       = errors.New("invalid job comment")
	ErrCommentNotReady      = errors.New("chapter zero is not committed")
	ErrCommentStaleAnchor   = errors.New("comment anchor is stale")
	ErrCommentJobTerminal   = errors.New("job is terminal")
	ErrCommentRetryConflict = errors.New("comment retry key has different contents")
	ErrCommentNotFound      = errors.New("job comment or attachment not found")
)

type commentWriteAuthorityKey struct{}

// WithCommentWriteAuthorizer installs an exact-job write policy from trusted
// host middleware. The returned stable writer identity namespaces retry keys.
// Unwrapped embedded runtimes and trusted ingresses use their existing policy.
func WithCommentWriteAuthorizer(ctx context.Context, authorize func(context.Context, JobKey) (string, error)) context.Context {
	return context.WithValue(ctx, commentWriteAuthorityKey{}, authorize)
}

func AuthorizeCommentWrite(ctx context.Context, key JobKey) (string, error) {
	if authorize, _ := ctx.Value(commentWriteAuthorityKey{}).(func(context.Context, JobKey) (string, error)); authorize != nil {
		identity, err := authorize(ctx, key)
		if err != nil || identity == "" {
			return "", ErrCellForbidden
		}
		return "host:" + identity, nil
	}
	if authority, ok := CellAuthorityFromContext(ctx); ok && authority.Principal != "" {
		return "cell:" + authority.Principal, nil
	}
	return "trusted", nil
}

type CommentAudience string

const (
	CommentHumanOnly  CommentAudience = "human-only"
	CommentInformTask CommentAudience = "inform-task"
)

type CommentV2 struct {
	ID         string           `json:"id"`
	Sequence   int64            `json:"sequence"`
	Anchor     int64            `json:"anchor"`
	RecordedAt time.Time        `json:"recordedAt"`
	Audience   CommentAudience  `json:"audience"`
	Payload    []byte           `json:"payloadBase64"`
	Artifacts  []StoredArtifact `json:"artifacts,omitempty"`
}

type PostCommentV2Request struct {
	JobKey          JobKey
	Anchor          int64
	RetryKey        string
	Payload         []byte
	Audience        CommentAudience
	ArtifactUploads []ArtifactUpload
}

// CommentTaskAccess selects the restricted live-lease projection. It never
// grants the history projection. Remote callers require their current token.
type CommentTaskAccess struct {
	JobKey     JobKey
	LeaseID    string
	WorkerID   string
	LeaseToken string
}

type CommentReadV2 struct {
	JobKey JobKey
	Task   *CommentTaskAccess
}

type ListCommentsV2Request struct {
	CommentReadV2
	After   int64
	Through *int64
	Limit   int
}

type CommentPageV2 struct {
	Comments  []CommentV2 `json:"comments"`
	Through   int64       `json:"through"`
	NextAfter *int64      `json:"nextAfter,omitempty"`
}

type CommentStartupV2 struct {
	LastResultOrdinal *int64 `json:"lastResultOrdinal,omitempty"`
	Through           int64  `json:"through"`
}

type GetCommentV2Request struct {
	CommentReadV2
	ID string
}

type OpenCommentArtifactV2Request struct {
	GetCommentV2Request
	Name string
}

type ChapterPositionV2 struct {
	Ordinal  int64 `json:"ordinal"`
	Position int64 `json:"position"`
}

type MixedChapterV2 struct {
	ChapterPositionV2
	Chapter   *Chapter
	Interlude *CommentV2
}

type MixedChapterSnapshotV2 struct {
	ThroughOrdinal  int64 `json:"throughOrdinal"`
	ThroughSequence int64 `json:"throughSequence"`
}

type ListMixedChaptersV2Request struct {
	JobKey       JobKey
	StartOrdinal int64
	After        *ChapterPositionV2
	Snapshot     *MixedChapterSnapshotV2
	Limit        int
}

type MixedChapterPageV2 struct {
	Snapshot MixedChapterSnapshotV2
	Items    []MixedChapterV2
	Next     *ChapterPositionV2
}

// CommentsV2 is an optional runtime capability. Comment sequences are local to
// a canonical job and do not consume numbered chapter ordinals.
type CommentsV2 interface {
	PostCommentV2(context.Context, PostCommentV2Request) (CommentV2, error)
	ListCommentsV2(context.Context, ListCommentsV2Request) (CommentPageV2, error)
	GetCommentV2(context.Context, GetCommentV2Request) (CommentV2, error)
	OpenCommentArtifactV2(context.Context, OpenCommentArtifactV2Request) (ArtifactReader, error)
	CommentStartupV2(context.Context, CommentTaskAccess) (CommentStartupV2, error)
	ListStartupCommentsV2(context.Context, CommentTaskAccess, CommentStartupV2, int64, int) (CommentPageV2, error)
	ListMixedChaptersV2(context.Context, ListMixedChaptersV2Request) (MixedChapterPageV2, error)
}
