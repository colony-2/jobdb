package provider

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

type provider struct {
	runtimecore.ChapterLog
	mu         sync.Mutex
	key        jobdb.JobKey
	lease      string
	numbered   []runtimecore.EncodedChapter
	interludes []entry
}

type entry struct {
	item             jobdb.Interlude
	key, fingerprint string
	files            []runtimecore.InterludeFile
}

var _ runtimecore.ChapterProvider = (*provider)(nil)

func (p *provider) AppendChapter(ctx context.Context, request jobdb.AppendChapterRequest) (jobdb.AppendChapterResult, error) {
	service := runtimecore.ChapterService{Guard: p, Numbered: p.appendNumbered, Projects: celltest.UnrestrictedProjects{}}
	return service.AppendChapter(ctx, request)
}

func (p *provider) appendNumbered(ctx context.Context, request jobdb.PutChapterRequest) error {
	encoded, err := runtimecore.EncodeChapter(runtimecore.EncodeChapterRequest{Chapter: request.Chapter})
	if err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if request.Ref.JobKey != p.key || request.LeaseID != p.lease {
		return jobdb.ErrExecutionLeaseLost
	}
	if worker, err := runtimecore.ChapterLeaseWorker(ctx, p.key, p.lease); err != nil || worker != "" && worker != "worker" {
		return jobdb.ErrExecutionLeaseLost
	}
	if request.Ref.Ordinal != encoded.Ordinal || encoded.Ordinal != int64(len(p.numbered)) {
		return jobdb.ErrConflict
	}
	p.numbered = append(p.numbered, encoded)
	return nil
}

func (p *provider) WithChapterView(ctx context.Context, read jobdb.InterludeRead, write bool, action func(runtimecore.ChapterView) error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if read.JobKey != p.key {
		return jobdb.ErrJobNotFound
	}
	if read.Task != nil {
		return jobdb.ErrLeasePermissionDenied
	}
	before := len(p.interludes)
	if err := action(view{p}); err != nil {
		p.interludes = p.interludes[:before]
		return err
	}
	return nil
}

type view struct{ *provider }

func (p view) State() (runtimecore.InterludeState, error) {
	return runtimecore.InterludeState{Tail: int64(len(p.numbered)) - 1, Through: int64(len(p.interludes))}, nil
}
func (p view) LastResultOrdinal() (*int64, error) { return nil, nil }
func (p view) Retry(key string) (jobdb.Interlude, string, error) {
	for _, item := range p.interludes {
		if item.key == key {
			return item.item, item.fingerprint, nil
		}
	}
	return jobdb.Interlude{}, "", nil
}
func (p view) Append(item jobdb.Interlude, key, fingerprint string, files []runtimecore.InterludeFile) error {
	p.interludes = append(p.interludes, entry{item, key, fingerprint, files})
	return nil
}
func (p view) List(selection runtimecore.InterludeRange) ([]jobdb.Interlude, error) {
	var out []jobdb.Interlude
	for _, record := range p.interludes {
		item := record.item
		if item.Sequence <= selection.After || item.Sequence > selection.Through || item.Anchor < selection.MinAnchor || selection.MaxAnchor != nil && item.Anchor > *selection.MaxAnchor || selection.TaskOnly && item.Audience != jobdb.InterludeInformTask {
			continue
		}
		out = append(out, item)
		if len(out) == selection.Limit {
			break
		}
	}
	return out, nil
}
func (p view) Get(id string, taskOnly bool) (jobdb.Interlude, error) {
	for _, record := range p.interludes {
		if record.item.ID == id && (!taskOnly || record.item.Audience == jobdb.InterludeInformTask) {
			return record.item, nil
		}
	}
	return jobdb.Interlude{}, jobdb.ErrInterludeNotFound
}
func (p view) Open(id, name string) (jobdb.ArtifactReader, error) {
	for _, record := range p.interludes {
		if record.item.ID != id {
			continue
		}
		for _, file := range record.files {
			if file.Descriptor.Name == name {
				return file.Reader(), nil
			}
		}
	}
	return nil, jobdb.ErrInterludeNotFound
}
func (p view) ListNumbered(start, through int64, limit int) ([]jobdb.Chapter, error) {
	var out []jobdb.Chapter
	for _, item := range p.numbered {
		if item.Ordinal < start || item.Ordinal > through {
			continue
		}
		chapter, err := runtimecore.DecodeChapter(item)
		if err != nil {
			return nil, err
		}
		out = append(out, chapter)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

type scheduler struct{ runtimecore.Scheduler }

func (scheduler) GetJob(_ context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	return runtimecore.StoredJob{JobKey: key, LeaseWorkerID: "worker"}, nil
}
func (scheduler) ValidateLease(_ context.Context, identity runtimecore.LeaseIdentity) (runtimecore.LeaseSnapshot, error) {
	if identity.LeaseID != "lease" || identity.WorkerID != "worker" {
		return runtimecore.LeaseSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	return runtimecore.LeaseSnapshot{}, nil
}

type schemas struct{ runtimecore.SchemaStore }

func TestPublicChapterProvider(t *testing.T) {
	ctx := context.Background()
	backend := &provider{key: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, lease: "lease"}
	config := runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{}, Scheduler: scheduler{}, Schemas: schemas{}, MaxChapterApplicationPayloadBytes: 4}
	if _, err := runtimecore.NewRuntime(config); err == nil {
		t.Fatal("nil chapter provider accepted")
	}
	config.Chapters = backend
	runtime, err := runtimecore.NewRuntime(config)
	if err != nil {
		t.Fatal(err)
	}
	numbered := jobdb.PutChapterRequest{LeaseID: backend.lease, Ref: jobdb.ChapterRef{JobKey: backend.key}, Chapter: jobdb.Chapter{TaskType: "task", CreatedAt: time.Now(), Body: jobdb.JobStartChapter{Input: jobdb.ApplicationInputBytes{Data: []byte(`{}`)}}}}
	if err := runtime.PutChapter(ctx, numbered); err != nil {
		t.Fatal(err)
	}
	anchor := int64(0)
	file := jobdb.ArtifactUpload{Name: "file.txt", Size: 2, Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("hi")), nil }}
	request := jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &jobdb.AppendInterludeRequest{JobKey: backend.key, Anchor: &anchor, RetryKey: "first", Payload: []byte("12345678"), ArtifactUploads: []jobdb.ArtifactUpload{file}}}
	if result, err := runtime.AppendChapter(ctx, request); !errors.Is(err, jobdb.ErrInvalidInterlude) || result.Interlude != nil {
		t.Fatalf("oversize append = %+v, %v; want no receipt and ErrInvalidInterlude", result, err)
	}
	request.Interlude.Payload = []byte("1234")
	result, err := runtime.AppendChapter(ctx, request)
	if err != nil || result.Interlude == nil {
		t.Fatalf("append: %+v, %v", result, err)
	}
	if result.Interlude.Sequence != 1 || string(result.Interlude.Payload) != "1234" {
		t.Fatalf("first committed receipt = %+v", result.Interlude)
	}
	read := jobdb.InterludeRead{JobKey: backend.key}
	artifact, err := runtime.OpenInterludeArtifact(ctx, jobdb.OpenInterludeArtifactRequest{GetInterludeRequest: jobdb.GetInterludeRequest{InterludeRead: read, ID: result.Interlude.ID}, Name: file.Name})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := artifact.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(reader)
	reader.Close()
	if err != nil || string(data) != "hi" {
		t.Fatalf("artifact = %q, %v", data, err)
	}
	numbered.Ref.Ordinal, numbered.Chapter.Ordinal = 1, 1
	if _, err := runtime.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: jobdb.ChapterNumbered, Numbered: &numbered}); err != nil {
		t.Fatal(err)
	}
	again, err := runtime.AppendChapter(ctx, request)
	if err != nil || again.Interlude == nil || again.Interlude.ID != result.Interlude.ID {
		t.Fatalf("retry: %+v, %v", again, err)
	}
	request.Interlude.RetryKey = "stale"
	if _, err := runtime.AppendChapter(ctx, request); !errors.Is(err, jobdb.ErrInterludeStaleAnchor) {
		t.Fatalf("stale: %v", err)
	}
	page, err := runtime.ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: backend.key})
	if err != nil || len(page.Items) != 3 || page.Items[0].Chapter == nil || page.Items[1].Interlude == nil || page.Items[1].Interlude.ID != result.Interlude.ID || page.Items[2].Chapter == nil {
		t.Fatalf("mixed: %+v, %v", page, err)
	}
}
