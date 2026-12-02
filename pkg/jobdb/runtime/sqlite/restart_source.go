package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/colony-2/jobdb/pkg/jobdb"
)

const exactPreparationSchema = `CREATE TABLE jobdb_job_preparations (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, request_id TEXT,
 descriptor BLOB NOT NULL, requested_cell TEXT NOT NULL, requested_repo TEXT NOT NULL,
 cell_id TEXT NOT NULL, cell_name TEXT NOT NULL, cell_repo TEXT NOT NULL,
 parent_job_id TEXT NOT NULL, prior_job_id TEXT NOT NULL, dependencies BLOB NOT NULL,
 PRIMARY KEY(tenant_id,job_id), UNIQUE(tenant_id,request_id),
 FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id)
); CREATE INDEX jobdb_job_preparations_cell_idx ON jobdb_job_preparations(tenant_id,cell_id);`

const restartSourceSchema = `CREATE TABLE jobdb_restart_sources (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, source_job_id TEXT NOT NULL,
 CHECK(job_id<>source_job_id), PRIMARY KEY(tenant_id,job_id)
);`

func installRetirementSchema(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, exactPreparationSchema+restartSourceSchema)
	return err
}

func markRetiredFormat(ctx context.Context, tx *sql.Tx) error {
	if err := validateRetainedSchemaForFormat(ctx, tx, retiredGoalFormat); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version=%d", retiredGoalFormat))
	return err
}

func visitCommittedRestartSources(ctx context.Context, tx *sql.Tx, format int, visit func(jobdb.JobKey, string) error, contradiction func(jobdb.JobKey, string, string) error) error {
	var haveStories bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM sqlite_schema WHERE type='table' AND name='jobdb_chapter_stories')`).Scan(&haveStories); err != nil {
		return err
	}
	chapterFields, chapterJoin := "0, NULL, NULL, NULL", ""
	if haveStories {
		chapterFields = "story.story_id IS NOT NULL, story.base_anthology_id, story.base_story_id, story.base_fork_ordinal"
		chapterJoin = `LEFT JOIN jobdb_chapter_stories story ON story.anthology_id=j.tenant_id AND story.story_id=j.job_id`
	}
	destinationKind, sourceKind := "", ""
	if format >= 13 {
		destinationKind = " AND j.record_kind='EXECUTION'"
		sourceKind = " AND source.record_kind='EXECUTION'"
	}
	return migrationRows(ctx, tx, `SELECT p.tenant_id,p.job_id,p.prior_job_id,p.parent_job_id,p.share_goal,p.descriptor,
		source.job_id IS NOT NULL, `+chapterFields+`
		FROM jobdb_goal_preparations p JOIN jobdb_jobs j USING(tenant_id,job_id)
		LEFT JOIN jobdb_jobs source ON source.tenant_id=p.tenant_id AND source.job_id=p.prior_job_id`+sourceKind+`
		`+chapterJoin+`
		WHERE p.goal_id=j.goal_id AND p.cell_id=j.cell_id AND p.cell_name=j.cell_name AND p.cell_repo=j.cell_repo
		AND p.parent_job_id=coalesce(j.parent_job_id,'')`+destinationKind+` ORDER BY p.tenant_id,p.job_id`, func(rows *sql.Rows) error {
		var destination jobdb.JobKey
		var prior, parent, descriptor string
		var shared, sourceExists, storyExists bool
		var baseTenant, baseStory sql.NullString
		var baseFork sql.NullInt64
		if err := rows.Scan(&destination.TenantId, &destination.JobId, &prior, &parent, &shared, &descriptor, &sourceExists, &storyExists, &baseTenant, &baseStory, &baseFork); err != nil {
			return err
		}
		kind, descriptorParent, _, restart, err := migrationDescriptor(descriptor)
		if prior == "" && kind != "restart" && !baseTenant.Valid && !baseStory.Valid && !baseFork.Valid {
			return nil
		}
		if err != nil || kind != "restart" || descriptorParent != parent || restart.ShareGoal != shared ||
			restart.PriorJobKey.TenantId != destination.TenantId || restart.PriorJobKey.JobId != prior || prior == destination.JobId ||
			(restart.ExecutionRestart == nil && restart.LastStepToKeep < 0) ||
			(restart.JobID != "" && restart.JobID != destination.JobId) {
			return contradiction(destination, "restart_source_descriptor_mismatch", "committed restart descriptor conflicts with its captured preparation")
		}
		if storyExists && (!baseTenant.Valid || !baseStory.Valid || !baseFork.Valid ||
			baseTenant.String != destination.TenantId || baseStory.String != prior || baseFork.Int64 < 0 ||
			(restart.ExecutionRestart == nil && baseFork.Int64 != restart.LastStepToKeep)) {
			return contradiction(destination, "restart_source_chapter_base_mismatch", "committed restart preparation conflicts with its immediate chapter base")
		}
		if !sourceExists || !storyExists {
			return nil
		}
		if restart.ExecutionRestart != nil {
			fork, witnessed, err := resolveRetirementRestartFork(ctx, tx, restart)
			if err != nil {
				return contradiction(destination, "restart_source_scope_mismatch", "cannot resolve committed restart scope from retained source history: "+err.Error())
			}
			if !witnessed {
				return nil
			}
			if baseFork.Int64 != fork {
				return contradiction(destination, "restart_source_chapter_base_mismatch", "resolved restart scope conflicts with its immediate chapter fork")
			}
		}
		return visit(destination, prior)
	})
}

func backfillRestartSources(ctx context.Context, tx *sql.Tx) error {
	return visitCommittedRestartSources(ctx, tx, retainedGoalFormat, func(destination jobdb.JobKey, prior string) error {
		return saveRestartSource(ctx, tx, destination, prior)
	}, func(destination jobdb.JobKey, _, message string) error {
		return fmt.Errorf("%s/%s: %s; resolve this inconsistent evidence on the old runtime", destination.TenantId, destination.JobId, message)
	})
}

func saveRestartSource(ctx context.Context, tx *sql.Tx, key jobdb.JobKey, prior string) error {
	if prior == "" {
		return nil
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO jobdb_restart_sources(tenant_id,job_id,source_job_id) VALUES(?,?,?)`, key.TenantId, key.JobId, prior)
	return err
}

func (r *Runtime) readableRestartSource(ctx context.Context, key jobdb.JobKey) (*jobdb.JobKey, error) {
	if jobdb.AuthorizeJobRead(ctx, key) != nil {
		return nil, nil
	}
	source := jobdb.JobKey{TenantId: key.TenantId}
	err := r.db.QueryRowContext(ctx, `SELECT link.source_job_id FROM jobdb_restart_sources link
		JOIN jobdb_jobs j ON j.tenant_id=link.tenant_id AND j.job_id=link.source_job_id
		WHERE link.tenant_id=? AND link.job_id=? AND j.hidden_at_ns IS NULL`, key.TenantId, key.JobId).Scan(&source.JobId)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if jobdb.AuthorizeJobRead(ctx, source) != nil {
		return nil, nil
	}
	return &source, nil
}
