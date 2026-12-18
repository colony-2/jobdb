package workflow

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/colony-2/jobdb/pkg/internal/commentinvocation"
	"github.com/colony-2/jobdb/pkg/jobdb"
)

type taskComments struct {
	api        jobdb.CommentsV2
	invocation context.Context
	lease      jobdb.ExecutionLease
	job        jobdb.JobKey
	workerID   string
	started    atomic.Bool
	listening  atomic.Bool
	mu         sync.Mutex
	binding    context.Context
	close      func() error
	closeErr   error
}

func (comments *taskComments) bind(ctx context.Context, access jobdb.CommentTaskAccess) (context.Context, error) {
	opener, ok := comments.api.(interface {
		OpenCommentInvocationV2(context.Context, jobdb.CommentTaskAccess, func() string) (context.Context, func() error, error)
	})
	if !ok {
		return ctx, nil
	}
	comments.mu.Lock()
	defer comments.mu.Unlock()
	if err := comments.invocation.Err(); err != nil {
		return nil, err
	}
	if comments.binding == nil {
		bound, closeBinding, err := opener.OpenCommentInvocationV2(comments.invocation, access, func() string { return executionLeaseToken(comments.lease) })
		if err != nil {
			return nil, err
		}
		comments.binding, comments.close = bound, closeBinding
	}
	return commentinvocation.Copy(ctx, comments.binding), nil
}

func (comments *taskComments) finish() error {
	comments.mu.Lock()
	defer comments.mu.Unlock()
	if comments.close != nil {
		comments.closeErr = comments.close()
		comments.close = nil
	}
	return comments.closeErr
}

func (comments *taskComments) access() (jobdb.CommentTaskAccess, error) {
	if comments == nil {
		return jobdb.CommentTaskAccess{}, jobdb.ErrCommentsUnsupported
	}
	if err := comments.invocation.Err(); err != nil {
		return jobdb.CommentTaskAccess{}, err
	}
	workerID := comments.workerID
	if identity, ok := comments.lease.(interface{ LeaseWorkerID() string }); ok && identity.LeaseWorkerID() != "" {
		workerID = identity.LeaseWorkerID()
	}
	return jobdb.CommentTaskAccess{JobKey: comments.job, LeaseID: comments.lease.LeaseID(), WorkerID: workerID, LeaseToken: executionLeaseToken(comments.lease)}, nil
}

// TaskCommentSubscriptionV2 belongs to one invocation. Startup is in ascending
// sequence order. Call Listen only after exposing the end of the startup batch.
// Neither opening nor listening changes durable workflow history.
type TaskCommentSubscriptionV2 struct {
	Startup  []jobdb.CommentV2
	Snapshot jobdb.CommentStartupV2
	comments *taskComments
	frontier int64
}

// StartCommentsV2 opts in at task startup. It returns an ordered batch from
// one snapshot and never replays side effects. Call once, at entry to Run.
func (tc TaskContext) StartCommentsV2(ctx context.Context) (*TaskCommentSubscriptionV2, error) {
	access, err := tc.comments.access()
	if err != nil {
		return nil, err
	}
	if !tc.comments.started.CompareAndSwap(false, true) {
		return nil, fmt.Errorf("task comments already started")
	}
	ctx, cancel := invocationCallContext(ctx, tc.comments.invocation)
	defer cancel()
	ctx, err = tc.comments.bind(ctx, access)
	if err != nil {
		return nil, err
	}
	snapshot, err := tc.comments.api.CommentStartupV2(ctx, access)
	if err != nil {
		return nil, err
	}
	subscription := &TaskCommentSubscriptionV2{Startup: []jobdb.CommentV2{}, Snapshot: snapshot, frontier: snapshot.Through, comments: tc.comments}
	var after int64
	for {
		access, err = tc.comments.access()
		if err != nil {
			return nil, err
		}
		page, err := tc.comments.api.ListStartupCommentsV2(ctx, access, snapshot, after, 100)
		if err != nil {
			return nil, err
		}
		subscription.Startup = append(subscription.Startup, page.Comments...)
		if page.NextAfter == nil {
			return subscription, nil
		}
		if *page.NextAfter <= after || *page.NextAfter > snapshot.Through {
			return nil, fmt.Errorf("invalid startup comment cursor")
		}
		after = *page.NextAfter
	}
}

// Listen starts best-effort delivery strictly after the startup frontier. The
// callback runs serially, outside the execution engine. A callback error or
// cancellation stops dispatch without failing or writing anything to the job.
// Callback code should respect its context; it must not make replay decisions.
func (subscription *TaskCommentSubscriptionV2) Listen(ctx context.Context, callback func(context.Context, jobdb.CommentV2) error) (context.CancelFunc, error) {
	if subscription == nil || callback == nil {
		return nil, jobdb.ErrInvalidComment
	}
	access, err := subscription.comments.access()
	if err != nil {
		return nil, err
	}
	if !subscription.comments.listening.CompareAndSwap(false, true) {
		return nil, fmt.Errorf("task comment listener already started")
	}
	ctx, cancel := invocationCallContext(ctx, subscription.comments.invocation)
	ctx, err = subscription.comments.bind(ctx, access)
	if err != nil {
		cancel()
		return nil, err
	}
	go func() {
		defer cancel()
		after := subscription.frontier
		canRecover := commentinvocation.FollowsReplacements(ctx)
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for ctx.Err() == nil {
			access, err := subscription.comments.access()
			if err != nil {
				return
			}
			page, err := subscription.comments.api.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: access.JobKey, Task: &access}, After: after, Limit: 100})
			switch {
			case err == nil:
				for _, item := range page.Comments {
					if ctx.Err() != nil {
						return
					}
					if item.Sequence <= after || item.Sequence > page.Through {
						return
					}
					after = item.Sequence
					if !dispatchComment(ctx, callback, item) {
						return
					}
				}
				if page.NextAfter != nil {
					if len(page.Comments) == 0 || *page.NextAfter != after {
						return
					}
					continue
				}
				after = max(after, page.Through)
			case errors.Is(err, jobdb.ErrExecutionLeaseLost), errors.Is(err, jobdb.ErrJobNotFound), errors.Is(err, jobdb.ErrCommentsUnsupported):
				return
			case errors.Is(err, jobdb.ErrLeasePermissionDenied) && !canRecover:
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return cancel, nil
}

func dispatchComment(ctx context.Context, callback func(context.Context, jobdb.CommentV2) error, item jobdb.CommentV2) (proceed bool) {
	defer func() {
		if recover() != nil {
			proceed = false
		}
	}()
	return callback(ctx, item) == nil
}

// ListCommentsV2 manually reads eligible comments, including older comments
// excluded from startup. The scope is always this live invocation's job.
func (tc TaskContext) ListCommentsV2(ctx context.Context, after int64, through *int64, limit int) (jobdb.CommentPageV2, error) {
	access, err := tc.comments.access()
	if err != nil {
		return jobdb.CommentPageV2{}, err
	}
	ctx, cancel := invocationCallContext(ctx, tc.comments.invocation)
	defer cancel()
	ctx, err = tc.comments.bind(ctx, access)
	if err != nil {
		return jobdb.CommentPageV2{}, err
	}
	return tc.comments.api.ListCommentsV2(ctx, jobdb.ListCommentsV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: access.JobKey, Task: &access}, After: after, Through: through, Limit: limit})
}

func (tc TaskContext) GetCommentV2(ctx context.Context, id string) (jobdb.CommentV2, error) {
	access, err := tc.comments.access()
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	ctx, cancel := invocationCallContext(ctx, tc.comments.invocation)
	defer cancel()
	ctx, err = tc.comments.bind(ctx, access)
	if err != nil {
		return jobdb.CommentV2{}, err
	}
	return tc.comments.api.GetCommentV2(ctx, jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: access.JobKey, Task: &access}, ID: id})
}

func (tc TaskContext) OpenCommentArtifactV2(ctx context.Context, id, name string) (jobdb.ArtifactReader, error) {
	access, err := tc.comments.access()
	if err != nil {
		return nil, err
	}
	ctx, cancel := invocationCallContext(ctx, tc.comments.invocation)
	defer cancel()
	ctx, err = tc.comments.bind(ctx, access)
	if err != nil {
		return nil, err
	}
	return tc.comments.api.OpenCommentArtifactV2(ctx, jobdb.OpenCommentArtifactV2Request{GetCommentV2Request: jobdb.GetCommentV2Request{CommentReadV2: jobdb.CommentReadV2{JobKey: access.JobKey, Task: &access}, ID: id}, Name: name})
}
