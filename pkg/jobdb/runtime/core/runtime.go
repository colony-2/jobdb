package runtimecore

import (
	"context"
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/projectcatalog"
)

// Runtime owns JobDB workflow semantics and delegates durable state to its
// backend ports. Its methods are being moved here from concrete runtimes.
type Runtime struct {
	jobdb.ProjectCatalog
	commentOperations
	projects jobdb.ProjectAdmission

	maxChapterApplicationPayloadBytes int64
	*configuration.Service
	cellConfigurations CellConfigurationReader
	secretProvider     jobdb.SecretProvider
	secretLimits       jobdb.SecretLimits
	scheduler          Scheduler
	chapters           ChapterLog
	schemas            *SchemaRegistry
	now                func() time.Time
}

type commentOperations = CommentService

var _ jobdb.WorkflowRuntime = (*Runtime)(nil)

// NewRuntime wires a JobDB runtime core to backend storage.
func NewRuntime(cfg Config) (*Runtime, error) {
	if cfg.Projects == nil {
		cfg.Projects = &projectcatalog.Service{}
	}
	if err := ValidateConfig(cfg); err != nil {
		return nil, err
	}
	schemas, err := NewSchemaRegistry(SchemaRegistryConfig{Store: cfg.Schemas, Now: cfg.Now, Projects: cfg.Projects})
	if err != nil {
		return nil, err
	}
	return &Runtime{
		ProjectCatalog: cfg.Projects, projects: cfg.Projects,
		commentOperations:                 CommentService{Guard: cfg.Comments, Projects: cfg.Projects, PayloadLimit: cfg.MaxChapterApplicationPayloadBytes, Now: cfg.Now},
		maxChapterApplicationPayloadBytes: cfg.MaxChapterApplicationPayloadBytes,
		Service:                           &configuration.Service{Store: cfg.Configurations, Limits: cfg.ConfigurationLimits, Projects: cfg.Projects},
		cellConfigurations:                cfg.CellConfigurations,
		scheduler:                         cfg.Scheduler,
		secretProvider:                    cfg.SecretProvider,
		secretLimits:                      cfg.SecretLimits,
		chapters:                          cfg.Chapters,
		schemas:                           schemas,
		now:                               nowFunc(cfg.Now),
	}, nil
}

// GetChapter returns a stored visible chapter.
func (r *Runtime) GetChapter(ctx context.Context, ref jobdb.ChapterRef) (result jobdb.Chapter, failure error) {
	if ref.JobKey.Validate() != nil || ref.Ordinal < 0 {
		return jobdb.Chapter{}, fmt.Errorf("invalid chapter reference")
	}
	defer func() { failure = jobdb.ClassifyRuntimeIO(failure, "get_chapter", &ref.JobKey, &ref.Ordinal) }()
	if err := r.requirePublishedJob(ctx, ref.JobKey); err != nil {
		return jobdb.Chapter{}, err
	}

	if err := r.validate(); err != nil {
		return jobdb.Chapter{}, err
	}
	if err := ref.JobKey.Validate(); err != nil {
		return jobdb.Chapter{}, err
	}
	if ref.Ordinal < 0 {
		return jobdb.Chapter{}, fmt.Errorf("chapter ordinal must be nonnegative")
	}
	stored, err := r.chapters.Get(ctx, ChapterLogKey{JobKey: ref.JobKey}, ref.Ordinal)
	if err != nil {
		return jobdb.Chapter{}, err
	}
	chapter, err := DecodeChapter(stored)
	return chapter, jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_chapter", &ref.JobKey, &ref.Ordinal)
}

// ListChapters returns visible chapters in ascending ordinal order.
func (r *Runtime) ListChapters(ctx context.Context, req jobdb.ListChaptersRequest) (result []jobdb.Chapter, failure error) {
	if req.JobKey.Validate() != nil || req.StartOrdinal < 0 || req.EndOrdinal != nil && *req.EndOrdinal < req.StartOrdinal {
		return nil, fmt.Errorf("invalid chapter range")
	}
	defer func() { failure = jobdb.ClassifyRuntimeIO(failure, "list_chapters", &req.JobKey, nil) }()
	if err := r.requirePublishedJob(ctx, req.JobKey); err != nil {
		return nil, err
	}

	if err := r.validate(); err != nil {
		return nil, err
	}
	if err := req.JobKey.Validate(); err != nil {
		return nil, err
	}
	if req.StartOrdinal < 0 || (req.EndOrdinal != nil && *req.EndOrdinal < req.StartOrdinal) {
		return nil, fmt.Errorf("invalid chapter ordinal range")
	}
	stored, err := r.chapters.List(ctx, ChapterLogKey{JobKey: req.JobKey}, ChapterRange{
		StartOrdinal: req.StartOrdinal, EndOrdinal: req.EndOrdinal,
	})
	if err != nil {
		return nil, err
	}
	chapters := make([]jobdb.Chapter, 0, len(stored))
	for _, encoded := range stored {
		chapter, err := DecodeChapter(encoded)
		if err != nil {
			return nil, jobdb.ClassifyExecutionInfrastructure(err, jobdb.ExecutionInfrastructureDurableDecode, "decode_chapter", &req.JobKey, &encoded.Ordinal)
		}
		chapters = append(chapters, chapter)
	}
	return chapters, nil
}

// OpenArtifact opens a committed chapter artifact.
func (r *Runtime) OpenArtifact(ctx context.Context, ref jobdb.ArtifactRef) (jobdb.ArtifactReader, error) {
	if err := r.requirePublishedJob(ctx, ref.JobKey); err != nil {
		return nil, err
	}

	if err := r.validate(); err != nil {
		return nil, err
	}
	if err := ref.JobKey.Validate(); err != nil {
		return nil, err
	}
	if ref.Ordinal < 0 || ref.Name == "" {
		return nil, fmt.Errorf("artifact ordinal and name are required")
	}
	return r.chapters.OpenArtifact(ctx, ArtifactLookup{
		JobKey: ref.JobKey, Ordinal: ref.Ordinal, Name: ref.Name, Digest: ref.Digest,
	})
}

func (r *Runtime) validate() error {
	if r == nil || r.scheduler == nil || r.chapters == nil || r.schemas == nil {
		return fmt.Errorf("runtime core is not configured")
	}
	return nil
}

func (r *Runtime) ChapterApplicationPayloadLimit() int64 { return r.maxChapterApplicationPayloadBytes }

type chapterRegistry struct {
	jobdb.JobSchemaRegistry
	limit int64
}

func (s chapterRegistry) ChapterApplicationPayloadLimit() int64 { return s.limit }
func (r *Runtime) chapterRegistry() chapterRegistry {
	return chapterRegistry{r.schemas, r.maxChapterApplicationPayloadBytes}
}

func (r *Runtime) requirePublishedJob(ctx context.Context, key jobdb.JobKey) error {
	if err := r.validate(); err != nil {
		return err
	}
	_, err := r.scheduler.GetJob(ctx, key)
	return err
}
