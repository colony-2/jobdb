package jobdb

import (
	"context"
	"errors"
	"time"
)

var (
	ErrInterludeReadsUnsupported = errors.New("job comments are unsupported")
	ErrInvalidInterlude          = errors.New("invalid job comment")
	ErrInterludeNotReady         = errors.New("chapter zero is not committed")
	ErrInterludeStaleAnchor      = errors.New("comment anchor is stale")
	ErrInterludeJobTerminal      = errors.New("job is terminal")
	ErrInterludeRetryConflict    = errors.New("comment retry key has different contents")
	ErrInterludeNotFound         = errors.New("job comment or attachment not found")
)

type commentWriteAuthorityKey struct{}

// WithInterludeWriteAuthorizer installs an exact-job write policy from trusted
// host middleware. The returned stable writer identity namespaces retry keys.
// Unwrapped embedded runtimes and trusted ingresses use their existing policy.
func WithInterludeWriteAuthorizer(ctx context.Context, authorize func(context.Context, JobKey) (string, error)) context.Context {
	return context.WithValue(ctx, commentWriteAuthorityKey{}, authorize)
}

func AuthorizeInterludeWrite(ctx context.Context, key JobKey) (string, error) {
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

type InterludeAudience string

const (
	InterludeHumanOnly  InterludeAudience = "human-only"
	InterludeInformTask InterludeAudience = "inform-task"
)

type Interlude struct {
	ID         string            `json:"id"`
	Sequence   int64             `json:"sequence"`
	Anchor     int64             `json:"anchor"`
	RecordedAt time.Time         `json:"recordedAt"`
	Audience   InterludeAudience `json:"audience"`
	Payload    []byte            `json:"payloadBase64"`
	Artifacts  []StoredArtifact  `json:"artifacts,omitempty"`
}

type AppendInterludeRequest struct {
	JobKey          JobKey
	Anchor          *int64
	RetryKey        string
	Payload         []byte
	Audience        InterludeAudience
	ArtifactUploads []ArtifactUpload
}

// InterludeTaskAccess selects the restricted live-lease projection. It never
// grants the history projection. Remote callers require their current token.
type InterludeTaskAccess struct {
	JobKey     JobKey
	LeaseID    string
	WorkerID   string
	LeaseToken string
}

type InterludeRead struct {
	JobKey JobKey
	Task   *InterludeTaskAccess
}

type ListInterludesRequest struct {
	InterludeRead
	After   int64
	Through *int64
	Limit   int
}

type InterludePage struct {
	Comments  []Interlude `json:"comments"`
	Through   int64       `json:"through"`
	NextAfter *int64      `json:"nextAfter,omitempty"`
}

type InterludeStartup struct {
	LastResultOrdinal *int64 `json:"lastResultOrdinal,omitempty"`
	Through           int64  `json:"through"`
}

type GetInterludeRequest struct {
	InterludeRead
	ID string
}

type OpenInterludeArtifactRequest struct {
	GetInterludeRequest
	Name string
}

type ChapterPositionV2 struct {
	Ordinal  int64 `json:"ordinal"`
	Position int64 `json:"position"`
}

type MixedChapterV2 struct {
	ChapterPositionV2
	Chapter   *Chapter
	Interlude *Interlude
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

// InterludeReader exposes the retained and live-task interlude projections. Sequences are local to
// a canonical job and do not consume numbered chapter ordinals.
type InterludeReader interface {
	ListInterludes(context.Context, ListInterludesRequest) (InterludePage, error)
	GetInterlude(context.Context, GetInterludeRequest) (Interlude, error)
	OpenInterludeArtifact(context.Context, OpenInterludeArtifactRequest) (ArtifactReader, error)
	InterludeStartup(context.Context, InterludeTaskAccess) (InterludeStartup, error)
	ListStartupInterludes(context.Context, InterludeTaskAccess, InterludeStartup, int64, int) (InterludePage, error)
	ListMixedChaptersV2(context.Context, ListMixedChaptersV2Request) (MixedChapterPageV2, error)
}
