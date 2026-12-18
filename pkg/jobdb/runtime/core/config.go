package runtimecore

import (
	"context"
	"fmt"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
)

// CellConfigurationReader reads only the local configuration for a retained cell key.
// Implementations must honor the context and return a caller-owned snapshot. Nil
// or empty Values means no overrides; a nonempty layer requires a valid revision
// that changes with the configuration. Storage failures must be returned as errors.
type CellConfigurationReader interface {
	ReadCellConfiguration(context.Context, jobdb.CellKey) (jobdb.ConfigurationSnapshot, error)
}

// Config wires the durable backend ports used by runtime core.
type Config struct {
	// Projects provides the catalog and durable write admission. Constructors never import projects.
	Projects jobdb.ProjectControl

	// MaxChapterApplicationPayloadBytes limits summed application bytes per chapter.
	// Zero uses 256 KiB; negative values are invalid. Metadata and artifacts are excluded.
	MaxChapterApplicationPayloadBytes int64
	Configurations                    configuration.Store
	ConfigurationLimits               jobdb.ConfigurationLimits
	// CellConfigurations optionally supplies the local layer for owning-lease reads.
	CellConfigurations CellConfigurationReader
	// SecretProvider is caller-owned and independent of scheduler and chapter storage.
	SecretProvider jobdb.SecretProvider
	SecretLimits   jobdb.SecretLimits
	Scheduler      Scheduler
	Chapters       ChapterLog
	Comments       CommentGuard
	Schemas        SchemaStore
	Now            func() time.Time
}

// ValidateConfig validates the public runtime-core backend wiring.
func ValidateConfig(cfg Config) error {
	if cfg.MaxChapterApplicationPayloadBytes < 0 {
		return fmt.Errorf("chapter application payload limit cannot be negative")
	}
	if cfg.Configurations == nil {
		return fmt.Errorf("runtime core configuration store is required")
	}
	if cfg.Scheduler == nil {
		return fmt.Errorf("runtime core scheduler is required")
	}
	if cfg.Chapters == nil {
		return fmt.Errorf("runtime core chapter log is required")
	}
	if cfg.Schemas == nil {
		return fmt.Errorf("runtime core schema store is required")
	}
	return nil
}

func nowFunc(now func() time.Time) func() time.Time {
	if now != nil {
		return func() time.Time {
			t := now()
			if t.IsZero() {
				return time.Now().UTC()
			}
			return t.UTC()
		}
	}
	return func() time.Time {
		return time.Now().UTC()
	}
}
