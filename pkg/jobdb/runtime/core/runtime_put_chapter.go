package runtimecore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/leaseauth"
)

func (r *Runtime) PutChapter(ctx context.Context, request jobdb.PutChapterRequest) error {
	_, err := r.AppendChapter(ctx, jobdb.AppendChapterRequest{Numbered: &request})
	return err
}

func (r *Runtime) AppendChapter(ctx context.Context, request jobdb.AppendChapterRequest) (jobdb.AppendChapterResult, error) {
	if err := r.validate(); err != nil {
		return jobdb.AppendChapterResult{}, err
	}
	if err := request.Validate(); err != nil {
		return jobdb.AppendChapterResult{}, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if numbered := request.Numbered; numbered != nil {
		if err := r.validateNumberedAppend(ctx, *numbered); err != nil {
			return jobdb.AppendChapterResult{}, err
		}
	} else if err := validateInterludePayload(request.Interlude.Payload, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.AppendChapterResult{}, err
	}
	return r.chapters.AppendChapter(ctx, request)
}

func (r *Runtime) validateNumberedAppend(ctx context.Context, request jobdb.PutChapterRequest) error {
	key := request.Ref.JobKey
	if err := key.Validate(); err != nil {
		return err
	}
	if request.LeaseID == "" {
		return fmt.Errorf("lease id is required for PutChapter")
	}
	if request.Ref.Ordinal < 0 || request.Chapter.Ordinal != request.Ref.Ordinal {
		return fmt.Errorf("chapter ordinal does not match target ordinal")
	}
	worker, err := ChapterLeaseWorker(ctx, key, request.LeaseID)
	if err != nil {
		return err
	}
	stored, err := r.scheduler.GetJob(ctx, key)
	if err != nil {
		return err
	}
	if stored.LeaseWorkerID == "" || worker != "" && worker != stored.LeaseWorkerID {
		return jobdb.ErrExecutionLeaseLost
	}
	if _, err := r.scheduler.ValidateLease(ctx, LeaseIdentity{JobKey: key, LeaseID: request.LeaseID, WorkerID: stored.LeaseWorkerID}); err != nil {
		return err
	}
	if err := jobdb.RequireProjectWrite(ctx, r.projects, key.TenantId); err != nil {
		return err
	}
	return ValidateOrdinaryChapter(ctx, r.chapterRegistry(), jobdb.JobSchemaKey{TenantId: key.TenantId, SchemaHash: stored.SchemaHash}, request.Chapter)
}

func prepareChapterWrite(chapter jobdb.Chapter, input []jobdb.ArtifactUpload) (jobdb.Chapter, []jobdb.ArtifactUpload, error) {
	if len(input) == 0 {
		if len(chapter.Artifacts) > 0 {
			return jobdb.Chapter{}, nil, fmt.Errorf("chapter has artifact descriptors but no uploads")
		}
		return chapter, nil, nil
	}
	descriptors := make([]jobdb.StoredArtifact, 0, len(input))
	uploads := make([]jobdb.ArtifactUpload, 0, len(input))
	for _, item := range input {
		if item.Name == "" || item.Open == nil {
			return jobdb.Chapter{}, nil, fmt.Errorf("artifact name and opener are required")
		}
		stream, err := item.Open()
		if err != nil {
			return jobdb.Chapter{}, nil, err
		}
		body, readErr := io.ReadAll(stream)
		closeErr := stream.Close()
		if readErr != nil {
			return jobdb.Chapter{}, nil, readErr
		}
		if closeErr != nil {
			return jobdb.Chapter{}, nil, closeErr
		}
		hash := sha256.Sum256(body)
		descriptors = append(descriptors, jobdb.StoredArtifact{
			Name: item.Name, Digest: fmt.Sprintf("%x", hash), Size: int64(len(body)),
		})
		copied := append([]byte(nil), body...)
		uploads = append(uploads, jobdb.ArtifactUpload{
			Name: item.Name, Size: int64(len(copied)),
			Open: func() (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(copied)), nil
			},
		})
	}
	if len(chapter.Artifacts) > 0 {
		if len(chapter.Artifacts) != len(descriptors) {
			return jobdb.Chapter{}, nil, fmt.Errorf("chapter artifact descriptor count differs from uploads")
		}
		for i, want := range chapter.Artifacts {
			got := descriptors[i]
			if want.Name != got.Name || (want.Size != 0 && want.Size != got.Size) ||
				(want.Digest != "" && want.Digest != got.Digest) {
				return jobdb.Chapter{}, nil, fmt.Errorf("chapter artifact %q differs from upload", got.Name)
			}
		}
	}
	chapter.Artifacts = descriptors
	return chapter, uploads, nil
}

func (r *Runtime) prepareChapterWrite(ctx context.Context, ch jobdb.Chapter, uploads []jobdb.ArtifactUpload) (jobdb.Chapter, []jobdb.ArtifactUpload, error) {
	if err := jobdb.ValidateChapterApplicationPayload(ctx, ch, r.ChapterApplicationPayloadLimit()); err != nil {
		return jobdb.Chapter{}, nil, err
	}
	return prepareChapterWrite(ch, uploads)
}

// ChapterLeaseWorker validates any authenticated transport claims against the
// target. Providers must still check the live lease and worker under their own
// commit lock. An empty worker denotes the existing trusted embedded path.
func ChapterLeaseWorker(ctx context.Context, key jobdb.JobKey, leaseID string) (string, error) {
	authenticated, err := leaseauth.Authorize(ctx, key, leaseID)
	if err != nil || !authenticated {
		return "", err
	}
	claims, _ := leaseauth.ClaimsFromContext(ctx)
	if claims.WorkerID == "" {
		return "", jobdb.ErrExecutionLeaseLost
	}
	return claims.WorkerID, nil
}
