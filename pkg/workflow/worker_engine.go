package workflow

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

type workerEngine struct {
	runtime        WorkflowRuntime
	logger         *slog.Logger
	workerID       string
	maxActive      int
	awaitThreshold time.Duration
	pollTenantId   string

	mu         sync.RWMutex
	workers    map[string]*WorkSet
	routes     []Route
	pollGroups []pollGroup
}

type pollGroup struct {
	routes         []Route
	metadataEquals []MetadataPredicate
}

func newWorkerEngine(runtime WorkflowRuntime, workers []WorkSet, opts RuntimeBuildOptions) (workerEngineAPI, error) {
	workerID, err := newRuntimeWorkerID()
	if err != nil {
		return nil, err
	}
	if len(workers) > 0 && opts.PollTenantId == "" {
		return nil, fmt.Errorf("worker poll tenantId is required when workers are registered")
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	engine := &workerEngine{
		runtime:        runtime,
		logger:         logger,
		workerID:       workerID,
		maxActive:      opts.MaxActive,
		awaitThreshold: opts.AwaitRecycleThreshold,
		pollTenantId:   opts.PollTenantId,
		workers:        make(map[string]*WorkSet),
	}
	for i := range workers {
		ws := workers[i]
		if err := engine.RegisterWorkers(&ws); err != nil {
			return nil, err
		}
	}
	return engine, nil
}

func (e *workerEngine) RegisterWorkers(workset *WorkSet) error {
	if workset == nil {
		return fmt.Errorf("workset is nil")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	jobType := workset.JobWorker.Name()
	if err := validateIdentifier(jobType); err != nil {
		return err
	}
	for taskType, worker := range workset.TaskWorkers {
		if err := validateIdentifier(taskType); err != nil {
			return err
		}
		if worker == nil || worker.Name() != taskType {
			return fmt.Errorf("task worker must match its registered task type")
		}
	}
	if _, ok := e.workers[jobType]; ok {
		return fmt.Errorf("worker %s already registered", jobType)
	}
	if e.pollTenantId == "" {
		return fmt.Errorf("worker poll tenantId is required when workers are registered")
	}
	clone := *workset
	versions, err := copyConsumerVersions(clone.Options.ConsumerVersions)
	if err != nil {
		return err
	}
	clone.Options.ConsumerVersions = versions
	predicates, err := MetadataPredicates(clone.Options.MetadataFilter)
	if err != nil {
		return err
	}
	if _, err := metadataPredicateSignature(predicates); err != nil {
		return err
	}
	clone.metadataEquals = predicates
	e.workers[jobType] = &clone
	e.refreshRoutesLocked()
	return nil
}

func (e *workerEngine) refreshRoutesLocked() {
	caps := make([]Route, 0, len(e.workers)*2)
	groupMap := make(map[string]*pollGroup)
	groupOrder := make([]string, 0, len(e.workers))
	for jobType, ws := range e.workers {
		caps = append(caps, Route{JobType: jobType})
		signature, err := metadataPredicateSignature(ws.metadataEquals)
		if err != nil {
			signature = ""
		}
		group := groupMap[signature]
		if group == nil {
			group = &pollGroup{
				metadataEquals: cloneMetadataPredicates(ws.metadataEquals),
			}
			groupMap[signature] = group
			groupOrder = append(groupOrder, signature)
		}
		group.routes = append(group.routes, Route{JobType: jobType})
		for taskType := range ws.TaskWorkers {
			route := workerRoute(jobType, taskType)
			caps = append(caps, route)
			group.routes = append(group.routes, route)
		}
	}
	e.routes = caps
	sortRoutes(e.routes)
	groups := make([]pollGroup, 0, len(groupOrder))
	for _, signature := range groupOrder {
		group := groupMap[signature]
		if group == nil {
			continue
		}
		sortRoutes(group.routes)
		groups = append(groups, pollGroup{
			routes:         append([]Route(nil), group.routes...),
			metadataEquals: cloneMetadataPredicates(group.metadataEquals),
		})
	}
	sort.Slice(groups, func(i, j int) bool {
		if len(groups[i].metadataEquals) == len(groups[j].metadataEquals) {
			left, _ := metadataPredicateSignature(groups[i].metadataEquals)
			right, _ := metadataPredicateSignature(groups[j].metadataEquals)
			return left < right
		}
		return len(groups[i].metadataEquals) < len(groups[j].metadataEquals)
	})
	e.pollGroups = groups
}

func (e *workerEngine) routesSnapshot() []Route {
	e.mu.RLock()
	defer e.mu.RUnlock()
	caps := make([]Route, len(e.routes))
	copy(caps, e.routes)
	return caps
}

func (e *workerEngine) pollGroupsSnapshot() []pollGroup {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]pollGroup, 0, len(e.pollGroups))
	for _, group := range e.pollGroups {
		out = append(out, pollGroup{
			routes:         append([]Route(nil), group.routes...),
			metadataEquals: cloneMetadataPredicates(group.metadataEquals),
		})
	}
	return out
}

func (e *workerEngine) workSetForRoute(route Route) (*WorkSet, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	jobType := route.JobType
	ws, ok := e.workers[jobType]
	return ws, ok
}

func (e *workerEngine) ReplayJobRun(ctx context.Context, req ReplayRunRequest) (JobData, error) {
	return replayRuntimeJob(ctx, e.runtime, e.lookupReplayWorkSet(req))
}

func (e *workerEngine) lookupReplayWorkSet(req ReplayRunRequest) *replayWorkSet {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return &replayWorkSet{
		engine:    e,
		jobKey:    req.JobKey,
		jobWorker: req.JobWorker,
		observer:  req.Observer,
	}
}

func (e *workerEngine) GetArtifact(tenantId string, key ArtifactKey) (Artifact, error) {
	ref := ChapterRef{
		JobKey: JobKey{
			TenantId: tenantId,
			JobId:    key.JobId,
		},
		Ordinal: key.TaskOrdinal,
	}
	chapter, err := e.runtime.GetChapter(context.Background(), ref)
	if err != nil {
		return nil, err
	}
	for _, art := range chapter.Artifacts {
		if art.Name != key.Name {
			continue
		}
		return newRuntimeBackedArtifact(e.runtime, ArtifactRef{
			JobKey:  ref.JobKey,
			Ordinal: ref.Ordinal,
			Name:    art.Name,
			Digest:  art.Digest,
		}, art.Size), nil
	}
	return nil, fmt.Errorf("artifact %s not found for job %s ordinal %d", key.Name, key.JobId, key.TaskOrdinal)
}

func (e *workerEngine) Run(ctx context.Context) {
	limit := e.maxActive
	if limit <= 0 {
		limit = 1
	}
	var wg sync.WaitGroup
	var workerSeq atomic.Uint64
	active := make(chan struct{}, limit)
	leaseDone := make(chan struct{}, limit)

	const (
		minPollInterval = 50 * time.Millisecond
		maxBackoff      = 30 * time.Second
		singleGroupWait = 20 * time.Second
		multiGroupWait  = 200 * time.Millisecond
	)
	backoff := minPollInterval
	nextGroup := 0

	for {
		if ctx.Err() != nil {
			break
		}
		for len(active) >= limit {
			select {
			case <-ctx.Done():
				wg.Wait()
				return
			case <-leaseDone:
			}
		}

		workerID := e.nextWorkerID(workerSeq.Add(1))
		groups := e.pollGroupsSnapshot()
		if len(groups) == 0 {
			if !sleepWithContext(ctx, multiGroupWait) {
				break
			}
			continue
		}
		nextGroup %= len(groups)
		started := time.Now()
		pollErrors := 0
		poll := func(index int, until *time.Time) bool {
			group := groups[index]
			leases, err := e.runtime.PollWork(ctx, PollWorkRequest{
				TenantId:       e.pollTenantId,
				WorkerID:       workerID,
				Routes:         group.routes,
				Limit:          1,
				LongPollUntil:  until,
				MetadataEquals: cloneMetadataPredicates(group.metadataEquals),
			})
			if err != nil {
				if ctx.Err() == nil {
					pollErrors++
					e.logger.Error("poll work failed", "worker", workerID, "error", err)
				}
				return false
			}
			if len(leases) == 0 {
				return false
			}

			active <- struct{}{}
			wg.Add(1)
			go func(lease ExecutionLease, workerID string) {
				defer wg.Done()
				defer func() {
					<-active
					select {
					case leaseDone <- struct{}{}:
					default:
					}
				}()
				e.runLease(ctx, lease, workerID)
			}(leases[0], workerID)
			nextGroup = (index + 1) % len(groups)
			return true
		}
		foundLease := false
		allFailed := false
		if len(groups) == 1 {
			until := started.Add(singleGroupWait)
			foundLease = poll(0, &until)
			allFailed = pollErrors != 0
		} else {
			waitIndex := -1
			for offset := range groups {
				if ctx.Err() != nil {
					break
				}
				index := (nextGroup + offset) % len(groups)
				previousErrors := pollErrors
				if poll(index, nil) {
					foundLease = true
					break
				}
				if waitIndex < 0 && pollErrors == previousErrors {
					waitIndex = index
				}
			}
			allFailed = pollErrors == len(groups)
			if !foundLease && waitIndex >= 0 && ctx.Err() == nil {
				until := time.Now().Add(multiGroupWait)
				foundLease = poll(waitIndex, &until)
				nextGroup = (waitIndex + 1) % len(groups)
			}
		}
		if ctx.Err() != nil {
			break
		}
		if foundLease {
			backoff = minPollInterval
			continue
		}
		if allFailed {
			if !sleepWithContext(ctx, backoff) {
				break
			}
			backoff = minDuration(backoff*2, maxBackoff)
			continue
		}
		backoff = minPollInterval
		if remaining := minPollInterval - time.Since(started); remaining > 0 && !sleepWithContext(ctx, remaining) {
			break
		}
	}

	wg.Wait()
}

func (e *workerEngine) nextWorkerID(seq uint64) string {
	if e.maxActive <= 1 && seq <= 1 {
		return e.workerID
	}
	return fmt.Sprintf("%s/%d", e.workerID, seq)
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func cloneMetadataPredicates(predicates []MetadataPredicate) []MetadataPredicate {
	if len(predicates) == 0 {
		return nil
	}
	out := make([]MetadataPredicate, 0, len(predicates))
	for _, predicate := range predicates {
		out = append(out, MetadataPredicate{
			Path:   append([]string(nil), predicate.Path...),
			Values: append([]any(nil), predicate.Values...),
		})
	}
	return out
}

func (e *workerEngine) runLease(ctx context.Context, lease ExecutionLease, workerID string) {
	workset, ok := e.workSetForRoute(lease.Route())
	if !ok {
		e.logger.Error("no workset found for route", "route", lease.Route(), "job", lease.Job().JobKey)
		return
	}
	_, _, err := runClaimedJobLease(ctx, e.runtime, workset, lease, claimedJobRunOptions{
		Logger:         e.logger,
		WorkerID:       workerID,
		AwaitThreshold: e.awaitThreshold,
	})
	if err != nil {
		e.logger.Error("job execution failed", "job", lease.Job().JobKey, "route", lease.Route(), "worker", workerID, "error", err)
	}
}

type replayWorkSet struct {
	engine    *workerEngine
	jobKey    JobKey
	jobWorker JobWorker
	observer  ReplayObserver
}

func replayRuntimeJob(ctx context.Context, runtime WorkflowRuntime, spec *replayWorkSet) (JobData, error) {
	if spec == nil || spec.engine == nil {
		return nil, fmt.Errorf("replay workset is required")
	}
	replayRuntime := newReplayReadOnlyRuntime(runtime)
	jobKey := spec.jobKey
	info, err := replayRuntime.GetJob(ctx, jobKey)
	if err != nil {
		return nil, err
	}
	if err := info.ValidateRecord(); err != nil {
		return nil, err
	}
	if info.RecordKind.IsTerminalRecord() {
		return nil, jobdb.ErrJobRecordOperationUnsupported
	}
	chapter, err := replayRuntime.GetChapter(ctx, ChapterRef{JobKey: jobKey, Ordinal: 0})
	if err != nil {
		if err == ErrChapterNotFound {
			return nil, ErrJobNotFound
		}
		return nil, err
	}
	meta, err := chapterMetaFromChapter(chapter)
	if err != nil {
		return nil, err
	}
	jobType := meta.TaskType
	if jobType == "" {
		jobType = chapter.TaskType
	}
	ws, ok := spec.engine.workSetForRoute(Route{JobType: jobType})
	if !ok {
		return nil, fmt.Errorf("job worker %s not registered", jobType)
	}
	if spec.jobWorker != nil {
		ws = &WorkSet{
			JobWorker:   spec.jobWorker,
			TaskWorkers: ws.TaskWorkers,
		}
	}

	runner := newWorkerRunner(replayRuntime, ws, nil, workerRunnerOptions{
		Cell:           jobdb.ResolvedCell{Cell: info.Cell, CellID: info.CellID, CellRepo: info.CellRepo},
		JobKey:         jobKey,
		Logger:         spec.engine.logger.With("job", jobKey.String(), "route", jobType),
		WorkerID:       spec.engine.workerID,
		Observer:       spec.observer,
		Replay:         true,
		AwaitThreshold: spec.engine.awaitThreshold,
	})
	runner.replayJobStatus = info.Status
	return runner.DoJob(ctx)
}

func sortRoutes(routes []Route) {
	sort.Slice(routes, func(i, j int) bool {
		if routes[i].JobType != routes[j].JobType {
			return routes[i].JobType < routes[j].JobType
		}
		return routes[i].TaskType < routes[j].TaskType
	})
}
