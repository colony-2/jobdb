package sqlite

import (
	"context"
	"database/sql"

	"github.com/colony-2/jobdb/pkg/jobdb"
	runtimecore "github.com/colony-2/jobdb/pkg/jobdb/runtime/core"
	"github.com/colony-2/jobdb/pkg/jobdb/runtime/sqlite/internal/commentstore"
)

type commentOperations = runtimecore.ChapterService
type commentGuard struct{ runtime *Runtime }

var _ jobdb.InterludeReader = (*Runtime)(nil)

func (r *Runtime) initComments() {
	r.commentOperations = commentOperations{Numbered: r.appendNumbered, Guard: commentGuard{r}, Projects: r.projects, PayloadLimit: r.ChapterApplicationPayloadLimit(), Now: r.now}
}

func (guard commentGuard) WithChapterView(ctx context.Context, request jobdb.InterludeRead, write bool, action func(runtimecore.ChapterView) error) error {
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
		view, err := commentstore.NewSQLView(ctx, tx, request.JobKey, terminal)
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
