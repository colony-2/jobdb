package sqlite

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/provider/runtimecodec"
)

func TestRuntimeSubmitJobCreatesInitialChapter(t *testing.T) {
	ctx := celltest.Context(context.Background())
	embedded, err := StartEmbeddedRuntime(ctx, WithProjects(celltest.UnrestrictedProjects{}))
	if err != nil {
		t.Fatalf("start runtime: %v", err)
	}
	defer embedded.Shutdown()

	handle, err := celltest.Submit(embedded.Runtime, ctx, jobdb.SubmitJobRequest{
		Job: jobdb.SubmitJob{Cell: "test", CellRepo: "example.test/test",
			TenantId: "tenant",
			JobType:  "job",
			JobID:    "job-1",
			Data:     jobdb.NewTaskDataOrPanic(map[string]int{"n": 1}),
		},
	})
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	chapter, err := embedded.Runtime.GetChapter(ctx, jobdb.ChapterRef{JobKey: handle.JobKey, Ordinal: 0})
	if err != nil {
		t.Fatalf("get chapter: %v", err)
	}
	chapterType, err := runtimecodec.ChapterType(chapter)
	if err != nil {
		t.Fatalf("chapter type: %v", err)
	}
	if chapterType != chapterTypeJobStart {
		t.Fatalf("chapter type = %s, want %s", chapterType, chapterTypeJobStart)
	}
}

func TestNewFromConfigProviderBlobStoreURIRequiresExplicitImport(t *testing.T) {
	_, err := NewFromConfig(celltest.Context(context.Background()), Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobdb.db"),
		BlobStoreURI: "s3://jobdb-artifacts?region=us-east-1",
	})
	if err == nil {
		t.Fatal("NewFromConfig returned nil error, want unsupported blob store scheme")
	}
	want := `unsupported blob store scheme "s3"`
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("NewFromConfig error = %q, want to contain %q", err.Error(), want)
	}
}
