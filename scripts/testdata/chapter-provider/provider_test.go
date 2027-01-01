package provider

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/configuration"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/remote"
	"github.com/stretchr/testify/require"
)

type provider struct {
	mu         sync.Mutex
	key        jobdb.JobKey
	lease      string
	terminal   bool
	failCommit bool
	failedID   string
	forks      map[runtimecore.ChapterLogKey][]runtimecore.EncodedChapter
	files      map[runtimecore.ArtifactLookup]runtimecore.InterludeFile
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
	if request.Ref.JobKey != p.key || request.LeaseID != p.lease || p.terminal {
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
	if read.Task != nil && (p.terminal || read.Task.LeaseID != p.lease || read.Task.WorkerID != "worker") {
		return jobdb.ErrExecutionLeaseLost
	}
	before := len(p.interludes)
	err := action(view{p})
	if err == nil && write && p.failCommit {
		if len(p.interludes) > before {
			p.failedID = p.interludes[before].item.ID
		}
		err = errors.New("injected commit failure")
	}
	if err != nil {
		p.interludes = p.interludes[:before]
		return err
	}
	return nil
}

type view struct{ *provider }

func (p view) State() (runtimecore.InterludeState, error) {
	return runtimecore.InterludeState{Tail: int64(len(p.numbered)) - 1, Through: int64(len(p.interludes)), Terminal: p.terminal}, nil
}
func (p view) LastResultOrdinal() (*int64, error) {
	for ordinal := len(p.numbered) - 1; ordinal >= 0; ordinal-- {
		chapter, err := runtimecore.DecodeChapter(p.numbered[ordinal])
		if err != nil {
			return nil, err
		}
		isResult, err := runtimecore.IsInterludeTaskResult(chapter)
		if err != nil {
			return nil, err
		}
		if isResult {
			value := int64(ordinal)
			return &value, nil
		}
	}
	return nil, nil
}
func copyInterlude(item jobdb.Interlude) jobdb.Interlude {
	item.Payload = append([]byte(nil), item.Payload...)
	item.Artifacts = append([]jobdb.StoredArtifact(nil), item.Artifacts...)
	return item
}

func (p view) Retry(key string) (jobdb.Interlude, string, error) {
	for _, item := range p.interludes {
		if item.key == key {
			return copyInterlude(item.item), item.fingerprint, nil
		}
	}
	return jobdb.Interlude{}, "", nil
}
func (p view) Append(item jobdb.Interlude, key, fingerprint string, files []runtimecore.InterludeFile) error {
	p.interludes = append(p.interludes, entry{copyInterlude(item), key, fingerprint, files})
	return nil
}
func (p view) List(selection runtimecore.InterludeRange) ([]jobdb.Interlude, error) {
	var out []jobdb.Interlude
	for _, record := range p.interludes {
		item := record.item
		if item.Sequence <= selection.After || item.Sequence > selection.Through || item.Anchor < selection.MinAnchor || selection.MaxAnchor != nil && item.Anchor > *selection.MaxAnchor || selection.TaskOnly && item.Audience != jobdb.InterludeInformTask {
			continue
		}
		out = append(out, copyInterlude(item))
		if len(out) == selection.Limit {
			break
		}
	}
	return out, nil
}
func (p view) Get(id string, taskOnly bool) (jobdb.Interlude, error) {
	for _, record := range p.interludes {
		if record.item.ID == id && (!taskOnly || record.item.Audience == jobdb.InterludeInformTask) {
			return copyInterlude(record.item), nil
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

type scheduler struct {
	runtimecore.Scheduler
	jobs map[jobdb.JobKey]runtimecore.StoredJob
}

func (s scheduler) GetJob(_ context.Context, key jobdb.JobKey) (runtimecore.StoredJob, error) {
	stored, ok := s.jobs[key]
	if !ok {
		return runtimecore.StoredJob{}, jobdb.ErrJobNotFound
	}
	return stored, nil
}
func (scheduler) PrepareJob(_ context.Context, request runtimecore.JobPreparation) (runtimecore.PreparedJob, error) {
	return runtimecore.PreparedJob{Key: request.Key}, nil
}
func (scheduler) DiscardJobPreparation(context.Context, jobdb.JobKey) error { return nil }
func (s scheduler) CreateJob(_ context.Context, request runtimecore.CreateJobRequest) (runtimecore.StoredJob, error) {
	stored := runtimecore.StoredJob{
		JobKey: request.JobKey, Cell: request.Cell, JobType: request.JobType,
		SchemaHash: request.SchemaHash, ParentJobID: request.ParentJobID,
		AppMetadata: request.AppMetadata, RunPolicy: request.RunPolicy,
		InitialPayloadDigest: request.InitialPayloadDigest, LeaseWorkerID: "worker",
	}
	s.jobs[stored.JobKey] = stored
	return stored, nil
}

func (scheduler) ValidateLease(_ context.Context, identity runtimecore.LeaseIdentity) (runtimecore.LeaseSnapshot, error) {
	if identity.LeaseID != "lease" || identity.WorkerID != "worker" {
		return runtimecore.LeaseSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	return runtimecore.LeaseSnapshot{}, nil
}

type liveScheduler struct {
	scheduler
	lease runtimecore.LeaseSnapshot
}

func (s liveScheduler) AcquireJobLease(_ context.Context, request runtimecore.JobLeaseRequest) (*runtimecore.LeaseSnapshot, error) {
	if request.JobKey != s.lease.Identity.JobKey || request.WorkerID != s.lease.Identity.WorkerID {
		return nil, jobdb.ErrExecutionLeaseLost
	}
	return &s.lease, nil
}

func (s liveScheduler) ValidateLease(_ context.Context, identity runtimecore.LeaseIdentity) (runtimecore.LeaseSnapshot, error) {
	if identity.JobKey != s.lease.Identity.JobKey || identity.LeaseID != s.lease.Identity.LeaseID || identity.WorkerID != s.lease.Identity.WorkerID || !s.lease.Identity.ExpiresAt.After(time.Now()) {
		return runtimecore.LeaseSnapshot{}, jobdb.ErrExecutionLeaseLost
	}
	return s.lease, nil
}

type schemas struct{ runtimecore.SchemaStore }

type denyProjectWrite struct{}

type projects struct{ celltest.UnrestrictedProjects }

func (projects) AdmitWrite(ctx context.Context, _ string) error {
	if ctx.Value(denyProjectWrite{}) != nil {
		return jobdb.ErrProjectAccessDenied
	}
	return nil
}

func TestPublicChapterProvider(t *testing.T) {
	ctx := context.Background()
	backend := &provider{key: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, lease: "lease"}
	scheduling := scheduler{jobs: map[jobdb.JobKey]runtimecore.StoredJob{
		backend.key: {JobKey: backend.key, LeaseWorkerID: "worker"},
	}}
	config := runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{}, Scheduler: scheduling, Schemas: schemas{}, MaxChapterApplicationPayloadBytes: 4}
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

func TestPublicChapterProviderHTTPLeaseRead(t *testing.T) {
	for _, scope := range []string{"tenants", "projects"} {
		t.Run(scope, func(t *testing.T) { testPublicChapterProviderHTTPLeaseRead(t, scope) })
	}
}

func testPublicChapterProviderHTTPLeaseRead(t *testing.T, scope string) {
	t.Helper()
	backend := &provider{key: jobdb.JobKey{TenantId: "tenant", JobId: "job"}, lease: "lease"}
	identity := runtimecore.LeaseIdentity{JobKey: backend.key, LeaseID: backend.lease, WorkerID: "worker", ExpiresAt: time.Now().Add(time.Minute)}
	cell := jobdb.ResolvedCell{Cell: "test", CellID: "test-id", CellRepo: "example.test/test"}
	scheduling := liveScheduler{
		scheduler: scheduler{jobs: map[jobdb.JobKey]runtimecore.StoredJob{
			backend.key: {JobKey: backend.key, Cell: cell, Lease: &identity, LeaseWorkerID: identity.WorkerID},
		}},
		lease: runtimecore.LeaseSnapshot{Identity: identity, Cell: cell, JobType: "job", RouteJobType: "job", WorkKind: runtimecore.WorkKindJob},
	}
	runtime, err := runtimecore.NewRuntime(runtimecore.Config{Projects: celltest.UnrestrictedProjects{}, Configurations: &configuration.MemoryStore{}, Scheduler: scheduling, Chapters: backend, Schemas: schemas{}})
	require.NoError(t, err)
	ctx := t.Context()
	put := func(ordinal int64, body jobdb.ChapterBody) {
		t.Helper()
		require.NoError(t, runtime.PutChapter(ctx, jobdb.PutChapterRequest{LeaseID: backend.lease, Ref: jobdb.ChapterRef{JobKey: backend.key, Ordinal: ordinal},
			Chapter: jobdb.Chapter{Ordinal: ordinal, TaskType: "task", CreatedAt: time.Now(), Body: body}}))
	}
	put(0, jobdb.JobStartChapter{Input: jobdb.ApplicationInputBytes{Data: []byte(`{}`)}})
	opts := remote.ServerOptions{LeaseTokenSigningKey: bytes.Repeat([]byte{0x81}, 32)}
	regular, err := remote.NewConsumerServerWithOptions(runtime, opts)
	require.NoError(t, err)
	isolated, err := remote.NewDelegationServerWithOptions(runtime, opts)
	require.NoError(t, err)
	unsupported, err := remote.NewConsumerServerWithOptions(unsupportedInterludeProvider{runtime, runtime, runtime, runtime}, opts)
	require.NoError(t, err)
	fixture := newInterludeHTTPFixture(t, backend.key, scope, backend.lease, regular, isolated, unsupported)
	var acquired struct {
		Lease struct{ LeaseToken string }
	}
	data := fixture.expect(t, http.MethodPost, "/v1/tenants/tenant/jobs/job/lease", "", `{"workerId":"worker","routes":[{"jobType":"job"}]}`, http.StatusOK, "")
	require.NoError(t, json.Unmarshal(data, &acquired))
	require.NotEmpty(t, acquired.Lease.LeaseToken)
	checkInterludeReadHTTP(t, fixture, interludeHTTPCredentials{owner: acquired.Lease.LeaseToken}, interludeHTTPAppender(t, ctx, runtime, backend.key), func() {
		put(1, jobdb.TaskAttemptOutcomeChapter{Outcome: jobdb.ApplicationOutputOutcome{Output: jobdb.ApplicationOutputBytes{Data: []byte(`0`)}}})
	}, func() {
		backend.mu.Lock()
		backend.terminal = true
		backend.mu.Unlock()
	})
}

func (p *provider) records(key runtimecore.ChapterLogKey) []runtimecore.EncodedChapter {
	if key.JobKey == p.key {
		return p.numbered
	}
	return p.forks[key]
}

func (p *provider) Create(ctx context.Context, key runtimecore.ChapterLogKey, chapter runtimecore.EncodedChapter) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.records(key)) != 0 || chapter.Ordinal != 0 {
		return jobdb.ErrConflict
	}
	for _, upload := range chapter.ArtifactUploads {
		reader, err := upload.Open()
		if err != nil {
			return err
		}
		data, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			return err
		}
		descriptor := jobdb.StoredArtifact{Name: upload.Name, Size: int64(len(data)), Digest: fmt.Sprintf("%x", sha256.Sum256(data))}
		if p.files == nil {
			p.files = make(map[runtimecore.ArtifactLookup]runtimecore.InterludeFile)
		}
		p.files[runtimecore.ArtifactLookup{JobKey: key.JobKey, Ordinal: chapter.Ordinal, Name: upload.Name}] = runtimecore.InterludeFile{Descriptor: descriptor, Data: data}
		chapter.Artifacts = append(chapter.Artifacts, descriptor)
	}
	chapter.ArtifactUploads = nil
	return p.appendRecord(key, chapter)
}

func (p *provider) appendRecord(key runtimecore.ChapterLogKey, chapter runtimecore.EncodedChapter) error {
	records := p.records(key)
	if chapter.Ordinal != int64(len(records)) {
		return jobdb.ErrConflict
	}
	chapter.Payload = append([]byte(nil), chapter.Payload...)
	records = append(records, chapter)
	if key.JobKey == p.key {
		p.numbered = records
	} else {
		if p.forks == nil {
			p.forks = make(map[runtimecore.ChapterLogKey][]runtimecore.EncodedChapter)
		}
		p.forks[key] = records
	}
	return nil
}

func (p *provider) Append(_ context.Context, key runtimecore.ChapterLogKey, chapter runtimecore.EncodedChapter) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.appendRecord(key, chapter)
}
func (p *provider) ClonePrefix(_ context.Context, req runtimecore.ClonePrefixRequest) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	records := p.records(req.SourceKey)
	if req.LastOrdinal < 0 || req.LastOrdinal >= int64(len(records)) {
		return jobdb.ErrChapterNotFound
	}
	if len(p.records(req.DestinationKey)) > 0 {
		return jobdb.ErrConflict
	}
	for _, chapter := range records[:req.LastOrdinal+1] {
		if err := p.appendRecord(req.DestinationKey, chapter); err != nil {
			return err
		}
	}
	for lookup, file := range p.files {
		if lookup.JobKey == req.SourceKey.JobKey && lookup.Ordinal <= req.LastOrdinal {
			lookup.JobKey = req.DestinationKey.JobKey
			p.files[lookup] = file
		}
	}
	if req.Append != nil {
		return p.appendRecord(req.DestinationKey, *req.Append)
	}
	return nil
}
func (p *provider) Get(_ context.Context, key runtimecore.ChapterLogKey, ordinal int64) (runtimecore.EncodedChapter, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	records := p.records(key)
	if ordinal < 0 || ordinal >= int64(len(records)) {
		return runtimecore.EncodedChapter{}, jobdb.ErrChapterNotFound
	}
	return copyRecord(records[ordinal]), nil
}
func copyRecord(chapter runtimecore.EncodedChapter) runtimecore.EncodedChapter {
	chapter.Payload = append([]byte(nil), chapter.Payload...)
	chapter.Artifacts = append([]jobdb.StoredArtifact(nil), chapter.Artifacts...)
	return chapter
}
func (p *provider) List(_ context.Context, key runtimecore.ChapterLogKey, selection runtimecore.ChapterRange) ([]runtimecore.EncodedChapter, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []runtimecore.EncodedChapter
	for _, chapter := range p.records(key) {
		if chapter.Ordinal >= selection.StartOrdinal && (selection.EndOrdinal == nil || chapter.Ordinal <= *selection.EndOrdinal) {
			out = append(out, copyRecord(chapter))
		}
	}
	return out, nil
}
func (p *provider) Count(_ context.Context, key runtimecore.ChapterLogKey) (int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return int64(len(p.records(key))), nil
}
func (p *provider) OpenArtifact(_ context.Context, lookup runtimecore.ArtifactLookup) (jobdb.ArtifactReader, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	digest := lookup.Digest
	lookup.Digest = ""
	file, ok := p.files[lookup]
	if !ok || digest != "" && file.Descriptor.Digest != digest {
		return nil, jobdb.ErrChapterNotFound
	}
	return file.Reader(), nil
}

func assertNumberedArtifact(t *testing.T, ctx context.Context, runtime *runtimecore.Runtime, key jobdb.JobKey) {
	t.Helper()
	const content = "numbered bytes"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
	artifact, err := runtime.OpenArtifact(ctx, jobdb.ArtifactRef{JobKey: key, Ordinal: 0, Name: "numbered.txt", Digest: digest})
	if err != nil {
		t.Fatal(err)
	}
	if artifact.Name() != "numbered.txt" || artifact.Size() != int64(len(content)) {
		t.Fatalf("artifact metadata for %v: name=%q size=%d", key, artifact.Name(), artifact.Size())
	}
	stream, err := artifact.Open()
	if err != nil {
		t.Fatal(err)
	}
	data, readErr := io.ReadAll(stream)
	if err := errors.Join(readErr, stream.Close()); err != nil || string(data) != content {
		t.Fatalf("numbered artifact for %v: %q, %v", key, data, err)
	}
}

func TestPublicProviderSnapshotsRollbackAndFences(t *testing.T) {
	ctx := context.Background()
	key := jobdb.JobKey{TenantId: "tenant", JobId: "job"}
	backend := &provider{key: key, lease: "lease"}
	runtime, err := runtimecore.NewRuntime(runtimecore.Config{Projects: projects{}, Configurations: &configuration.MemoryStore{}, Scheduler: scheduler{jobs: make(map[jobdb.JobKey]runtimecore.StoredJob)}, Schemas: schemas{}, Chapters: backend})
	if err != nil {
		t.Fatal(err)
	}
	submitted, err := runtime.SubmitJob(celltest.Context(ctx), jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{
		TenantId: key.TenantId, JobID: key.JobId, JobType: "task", Cell: "test",
		Data: jobdb.NewTaskDataOrPanic(map[string]string{"source": "fixture"}, jobdb.NewArtifactFromBytes("numbered.txt", []byte("numbered bytes"))),
	}})
	if err != nil || submitted.JobKey != key {
		t.Fatalf("submit: %+v, %v", submitted, err)
	}
	assertNumberedArtifact(t, ctx, runtime, key)
	file := jobdb.ArtifactUpload{Name: "interlude.txt", Size: 2, Open: func() (io.ReadCloser, error) { return io.NopCloser(strings.NewReader("hi")), nil }}
	writer := jobdb.WithInterludeWriteAuthorizer(ctx, func(context.Context, jobdb.JobKey) (string, error) { return "writer", nil })
	blocked := jobdb.WithInterludeWriteAuthorizer(ctx, func(context.Context, jobdb.JobKey) (string, error) { return "", jobdb.ErrCellForbidden })
	anchor := int64(0)
	request := jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &jobdb.AppendInterludeRequest{JobKey: key, Anchor: &anchor, RetryKey: "first", Payload: []byte("hello"), Audience: jobdb.InterludeInformTask, ArtifactUploads: []jobdb.ArtifactUpload{file}}}
	backend.failCommit = true
	if got, err := runtime.AppendChapter(writer, request); err == nil || got.Interlude != nil || len(backend.interludes) != 0 {
		t.Fatalf("rollback: %+v, %v", got, err)
	}
	if backend.failedID == "" {
		t.Fatal("write did not reach the commit boundary")
	}
	failed := jobdb.GetInterludeRequest{InterludeRead: jobdb.InterludeRead{JobKey: key}, ID: backend.failedID}
	if _, err := runtime.GetInterlude(ctx, failed); !errors.Is(err, jobdb.ErrInterludeNotFound) {
		t.Fatalf("rolled-back receipt is visible: %v", err)
	}
	if _, err := runtime.OpenInterludeArtifact(ctx, jobdb.OpenInterludeArtifactRequest{GetInterludeRequest: failed, Name: file.Name}); !errors.Is(err, jobdb.ErrInterludeNotFound) {
		t.Fatalf("rolled-back attachment is visible: %v", err)
	}
	backend.failCommit = false
	result, err := runtime.AppendChapter(writer, request)
	if err != nil || result.Interlude == nil {
		t.Fatalf("commit: %+v %v", result, err)
	}
	appendInterlude := func(retryKey string, audience jobdb.InterludeAudience) string {
		t.Helper()
		item := *request.Interlude
		item.RetryKey, item.Audience = retryKey, audience
		appended, err := runtime.AppendChapter(writer, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &item})
		if err != nil || appended.Interlude == nil {
			t.Fatalf("append %s: %+v, %v", retryKey, appended, err)
		}
		return appended.Interlude.ID
	}
	before := appendInterlude("before snapshot", jobdb.InterludeInformTask)
	task := jobdb.InterludeTaskAccess{JobKey: key, LeaseID: "lease", WorkerID: "worker"}
	startup, err := runtime.InterludeStartup(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	first, err := runtime.ListStartupInterludes(ctx, task, startup, 0, 1)
	if err != nil || first.NextAfter == nil || len(first.Comments) != 1 || first.Comments[0].ID != result.Interlude.ID {
		t.Fatalf("startup first page: %+v, %v", first, err)
	}
	mixed, err := runtime.ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: key, Limit: 1})
	if err != nil || mixed.Next == nil || len(mixed.Items) != 1 || mixed.Items[0].Chapter == nil || mixed.Items[0].Chapter.Ordinal != 0 {
		t.Fatalf("mixed: %+v %v", mixed, err)
	}
	later := appendInterlude("after snapshot", jobdb.InterludeInformTask)
	human := appendInterlude("human only", jobdb.InterludeHumanOnly)
	numbered := jobdb.PutChapterRequest{
		LeaseID: "lease", Ref: jobdb.ChapterRef{JobKey: key, Ordinal: 1},
		Chapter: jobdb.Chapter{Ordinal: 1, TaskType: "task", CreatedAt: time.Now(), Body: jobdb.AdditionalInputChapter{Input: jobdb.ApplicationInputBytes{Data: []byte(`{}`)}}},
	}
	appendNumbered := func(ctx context.Context) error {
		_, err := runtime.AppendChapter(ctx, jobdb.AppendChapterRequest{Kind: jobdb.ChapterNumbered, Numbered: &numbered})
		return err
	}
	assertNumberedDenied := func(ctx context.Context, reason string, want error, lastOrdinal int64) {
		t.Helper()
		if err := appendNumbered(ctx); !errors.Is(err, want) {
			t.Fatalf("%s numbered append: got %v, want %v", reason, err, want)
		}
		history, err := runtime.ListChapters(context.Background(), jobdb.ListChaptersRequest{JobKey: key})
		if err != nil || int64(len(history)) != lastOrdinal+1 || history[len(history)-1].Ordinal != lastOrdinal {
			t.Fatalf("%s numbered append changed the tail: %+v, %v", reason, history, err)
		}
	}
	backend.lease = "rotated"
	assertNumberedDenied(ctx, "stale lease", jobdb.ErrExecutionLeaseLost, 0)
	if _, err = runtime.InterludeStartup(ctx, task); !errors.Is(err, jobdb.ErrExecutionLeaseLost) {
		t.Fatalf("stale task: %v", err)
	}
	backend.lease = "lease"
	assertNumberedDenied(context.WithValue(ctx, denyProjectWrite{}, true), "project denied", jobdb.ErrProjectAccessDenied, 0)
	if err = appendNumbered(ctx); err != nil {
		t.Fatalf("authorized numbered append: %v", err)
	}
	page, err := runtime.ListStartupInterludes(ctx, task, startup, *first.NextAfter, 10)
	if err != nil || page.NextAfter != nil || len(page.Comments) != 1 || page.Comments[0].ID != before {
		t.Fatalf("pinned startup continuation: %+v, %v", page, err)
	}
	current, err := runtime.InterludeStartup(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	page, err = runtime.ListStartupInterludes(ctx, task, current, 0, 10)
	if err != nil || len(page.Comments) != 4 || page.Comments[0].ID != result.Interlude.ID || page.Comments[1].ID != before || page.Comments[2].ID != later || page.Comments[3].ID != human {
		t.Fatalf("fresh task startup (both audiences): %+v, %v", page, err)
	}
	rest, err := runtime.ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: key, Snapshot: &mixed.Snapshot, After: mixed.Next})
	if err != nil || rest.Next != nil || len(rest.Items) != 2 || rest.Items[0].Interlude == nil || rest.Items[0].Interlude.ID != result.Interlude.ID || rest.Items[1].Interlude == nil || rest.Items[1].Interlude.ID != before {
		t.Fatalf("pinned mixed continuation: %+v, %v", rest, err)
	}
	fresh, err := runtime.ListMixedChaptersV2(ctx, jobdb.ListMixedChaptersV2Request{JobKey: key})
	if err != nil || len(fresh.Items) != 6 || fresh.Items[3].Interlude == nil || fresh.Items[3].Interlude.ID != later || fresh.Items[4].Interlude == nil || fresh.Items[4].Interlude.ID != human || fresh.Items[5].Chapter == nil || fresh.Items[5].Chapter.Ordinal != 1 {
		t.Fatalf("fresh mixed history (includes later writes): %+v, %v", fresh, err)
	}
	sourceHistory, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: key})
	if err != nil || len(sourceHistory) != 2 || sourceHistory[0].Ordinal != 0 || sourceHistory[1].Ordinal != 1 {
		t.Fatalf("numbered replay input: %+v %v", sourceHistory, err)
	}
	fork, err := runtime.SubmitRestartJob(celltest.Context(ctx), jobdb.SubmitRestartJobRequest{Job: jobdb.SubmitRestartJob{
		Cell: "test", PriorJobKey: key, JobID: "fork", LastStepToKeep: 0,
	}})
	if err != nil {
		t.Fatal(err)
	}
	history, err := runtime.ListChapters(ctx, jobdb.ListChaptersRequest{JobKey: fork.JobKey})
	if err != nil || len(history) != 1 || history[0].Ordinal != 0 {
		t.Fatalf("numbered fork: %+v %v", history, err)
	}
	assertNumberedArtifact(t, ctx, runtime, fork.JobKey)
	backend.terminal = true
	numbered.Ref.Ordinal, numbered.Chapter.Ordinal = 2, 2
	assertNumberedDenied(ctx, "terminal", jobdb.ErrExecutionLeaseLost, 1)
	retry, err := runtime.AppendChapter(writer, request)
	if err != nil || retry.Interlude == nil || retry.Interlude.ID != result.Interlude.ID {
		t.Fatalf("terminal retry: %+v %v", retry, err)
	}
	if _, err = runtime.AppendChapter(blocked, request); !errors.Is(err, jobdb.ErrCellForbidden) {
		t.Fatalf("unauthorized retry: %v", err)
	}
	conflicting := *request.Interlude
	conflicting.Payload = []byte("changed")
	if _, err = runtime.AppendChapter(writer, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &conflicting}); !errors.Is(err, jobdb.ErrInterludeRetryConflict) {
		t.Fatalf("conflicting retry: %v", err)
	}
	conflicting.RetryKey = "new"
	if _, err = runtime.AppendChapter(writer, jobdb.AppendChapterRequest{Kind: jobdb.ChapterInterlude, Interlude: &conflicting}); !errors.Is(err, jobdb.ErrInterludeJobTerminal) {
		t.Fatalf("new terminal write: %v", err)
	}
	if _, err = runtime.InterludeStartup(ctx, task); !errors.Is(err, jobdb.ErrExecutionLeaseLost) {
		t.Fatalf("stale task: %v", err)
	}
}
