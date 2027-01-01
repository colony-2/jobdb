package runtimecore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"

	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

type readTestScheduler struct{ runtimecore.Scheduler }

func (readTestScheduler) GetJob(_ context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	return runtimecore.StoredJob{JobKey: key, Cell: jobdb.ResolvedCell{Cell: "test", CellID: "cell", CellRepo: "example.test/test"}}, nil
}

type readTestSchemas struct{ runtimecore.SchemaStore }

func TestNewRuntimeDoesNotAccessProviderStorage(t *testing.T) {
	type projects struct{ jobdb.ProjectControl }
	type configurations struct{ configuration.Store }
	type scheduler struct{ runtimecore.Scheduler }
	type chapters struct{ runtimecore.ChapterProvider }
	type schemas struct{ runtimecore.SchemaStore }
	_, err := runtimecore.NewRuntime(runtimecore.Config{
		Projects:       projects{},
		Configurations: configurations{},
		CellConfigurations: cellConfigurationReadFunc(func(context.Context, jobdb.CellKey) (jobdb.ConfigurationSnapshot, error) {
			t.Fatal("constructor read cell configuration")
			return jobdb.ConfigurationSnapshot{}, nil
		}),
		SecretProvider: coreSecretProvider(func(context.Context, jobdb.SecretResolveRequest) (jobdb.SecretResolveResult, error) {
			t.Fatal("constructor resolved a secret")
			return jobdb.SecretResolveResult{}, nil
		}),
		Scheduler: scheduler{},
		Chapters:  chapters{},
		Schemas:   schemas{},
	})
	if err != nil {
		t.Fatalf("compose runtime: %v", err)
	}
}

type readTestChapters struct {
	runtimecore.ChapterProvider
	encoded runtimecore.EncodedChapter
}

func (s readTestChapters) Get(_ context.Context, _ runtimecore.ChapterLogKey, ordinal int64) (runtimecore.EncodedChapter, error) {
	if ordinal != s.encoded.Ordinal {
		return runtimecore.EncodedChapter{}, jobdb.ErrChapterNotFound
	}
	return s.encoded, nil
}

func (s readTestChapters) List(_ context.Context, _ runtimecore.ChapterLogKey, rng runtimecore.ChapterRange) ([]runtimecore.EncodedChapter, error) {
	if s.encoded.Ordinal < rng.StartOrdinal || (rng.EndOrdinal != nil && s.encoded.Ordinal > *rng.EndOrdinal) {
		return nil, nil
	}
	return []runtimecore.EncodedChapter{s.encoded}, nil
}

func (s readTestChapters) Count(context.Context, runtimecore.ChapterLogKey) (int64, error) {
	return s.encoded.Ordinal + 1, nil
}

func TestRuntimeReadsChapterThroughPublicPort(t *testing.T) {
	key := jobdb.JobKey{TenantId: "tenant", JobId: "job"}
	want := jobdb.Chapter{
		Ordinal: 0, TaskType: "collect", CreatedAt: time.Now().UTC().Truncate(time.Microsecond),
		Body: jobdb.JobStartChapter{Input: jobdb.ApplicationInputBytes{Data: []byte(`{"item":1}`)}},
	}
	encoded, err := runtimecore.EncodeChapter(runtimecore.EncodeChapterRequest{Chapter: want})
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{Projects: celltest.UnrestrictedProjects{}},
		Scheduler: readTestScheduler{}, Chapters: readTestChapters{encoded: encoded},
		Schemas: readTestSchemas{},
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := runtime.GetChapter(celltest.Context(context.Background()), jobdb.ChapterRef{JobKey: key, Ordinal: 0})
	if err != nil || got.TaskType != want.TaskType || got.Ordinal != want.Ordinal {
		t.Fatalf("get chapter = %+v, %v", got, err)
	}
	start, ok := got.Body.(jobdb.JobStartChapter)
	if !ok || string(start.Input.Data) != `{"item":1}` {
		t.Fatalf("decoded chapter body = %#v", got.Body)
	}
	chapters, err := runtime.ListChapters(celltest.Context(context.Background()), jobdb.ListChaptersRequest{JobKey: key})
	if err != nil || len(chapters) != 1 || chapters[0].TaskType != "collect" {
		t.Fatalf("list chapters = %+v, %v", chapters, err)
	}
	if _, err := runtime.GetChapter(celltest.Context(context.Background()), jobdb.ChapterRef{JobKey: key, Ordinal: 1}); !errors.Is(err, jobdb.ErrChapterNotFound) {
		t.Fatalf("missing chapter = %v", err)
	}
}
