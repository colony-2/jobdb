package sqlite

import (
	"context"
	"database/sql"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/commentstore"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
)

type commentOperations = runtimecore.CommentService
type commentGuard struct{ runtime *Runtime }

var _ jobdb.CommentsV2 = (*Runtime)(nil)

func (r *Runtime) initComments() {
	r.commentOperations = commentOperations{Guard: commentGuard{r}, Projects: r.projects, PayloadLimit: r.ChapterApplicationPayloadLimit(), Now: r.now}
}

func (guard commentGuard) WithCommentView(ctx context.Context, request jobdb.CommentReadV2, write bool, action func(runtimecore.CommentView) error) error {
	runtime := guard.runtime
	readView := func(tx *sql.Tx) error {
		row, err := runtime.loadJobRowTx(ctx, tx, request.JobKey)
		if err != nil {
			return err
		}
		if task := request.Task; task != nil {
			if err := validateLeaseRow(row, task.LeaseID, task.WorkerID, runtime.now()); err != nil {
				return err
			}
		}
		terminal := row.archivedAtNS.Valid || row.cancelRequested || row.recordKind.IsTerminalRecord()
		view, err := commentstore.NewSQLView(ctx, tx, request.JobKey, false, terminal, write)
		if err != nil {
			return err
		}
		return action(view)
	}
	if write {
		return runtime.withTx(ctx, readView)
	}
	tx, err := runtime.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	return readView(tx)
}
