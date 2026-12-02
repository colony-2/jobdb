package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/waitstate"
)

func inspectRetirementInput(ctx context.Context, tx *sql.Tx, report *GoalMigrationReport) error {
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&report.SourceFormat); err != nil {
		return err
	}
	if report.SourceFormat == retiredGoalFormat || report.SourceFormat == currentFormat {
		if err := validateRetainedSchemaForFormat(ctx, tx, report.SourceFormat); err != nil {
			report.issue("inconsistent_schema", "", "", "", "", err.Error())
		}
		if err := checkMigrationIntegrity(ctx, tx, report); err != nil {
			return err
		}
		if err := report.finish(); err != nil {
			return err
		}
		report.Verdict = "READY"
		if report.SourceFormat == currentFormat {
			report.Verdict = "CURRENT"
		}
		return nil
	}
	if err := inspectGoalMigration(ctx, tx, report); err != nil {
		return err
	}
	if report.Verdict == "EMPTY" {
		report.issue("unsupported_format", "", "", "", "", "empty database has no legacy runtime format")
		return report.finish()
	}
	for _, group := range [][]retirementTable{
		{{jobMetadataTable, jobMetadataSchemaSQL}, {jobMetadataEventsTable, jobMetadataEventsSchemaSQL}},
		{{cellConfigurationTable, cellConfigurationSchema}},
		{{supersededTable, supersededSchema}, {handoffReceiptTable, handoffReceiptSchema}},
	} {
		if err := inspectRetirementAdditiveGroup(ctx, tx, report, group); err != nil {
			return err
		}
	}
	if err := inspectRetirementWaits(ctx, tx, report); err != nil {
		return err
	}
	if err := visitCommittedRestartSources(ctx, tx, report.SourceFormat, func(jobdb.JobKey, string) error { return nil }, func(destination jobdb.JobKey, code, message string) error {
		report.issue(code, destination.TenantId, "", destination.JobId, "", message+"; resolve this inconsistent evidence on the old runtime")
		return nil
	}); err != nil {
		return err
	}
	if err := migrationRows(ctx, tx, `SELECT p.tenant_id,p.job_id,j.job_id IS NOT NULL,
		p.goal_id=j.goal_id AND p.cell_id=j.cell_id AND p.cell_name=j.cell_name AND p.cell_repo=j.cell_repo AND p.parent_job_id=coalesce(j.parent_job_id,'')
		FROM jobdb_goal_preparations p LEFT JOIN jobdb_jobs j USING(tenant_id,job_id) ORDER BY p.tenant_id,p.job_id`, func(rows *sql.Rows) error {
		var tenantID, jobID string
		var published bool
		var identityMatches sql.NullBool
		if err := rows.Scan(&tenantID, &jobID, &published, &identityMatches); err != nil {
			return err
		}
		if !published {
			report.issue("unfinished_preparation", tenantID, "", jobID, "", "resolve this unpublished submission, restart, or append on the old runtime")
		} else if !identityMatches.Bool {
			report.issue("preparation_identity_mismatch", tenantID, "", jobID, "", "reservation identity differs from the published job")
		}
		return nil
	}); err != nil {
		return err
	}
	var handoffTable bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name=?)`, handoffReceiptTable).Scan(&handoffTable); err != nil {
		return err
	}
	if handoffTable && !hasMigrationError(report, "inconsistent_additive_schema") {
		if err := migrationRows(ctx, tx, `SELECT tenant_id,job_id FROM jobdb_handoff_receipts WHERE outcome='' ORDER BY tenant_id,job_id`, func(rows *sql.Rows) error {
			var tenantID, jobID string
			if err := rows.Scan(&tenantID, &jobID); err != nil {
				return err
			}
			report.issue("unfinished_handoff", tenantID, "", jobID, "", "resolve this incomplete supersession handoff on the old runtime")
			return nil
		}); err != nil {
			return err
		}
	}
	return report.finish()
}

type retirementTable struct{ name, ddl string }

func inspectRetirementAdditiveGroup(ctx context.Context, tx *sql.Tx, report *GoalMigrationReport, group []retirementTable) error {
	present := 0
	for _, table := range group {
		var kind string
		var ddl sql.NullString
		err := tx.QueryRowContext(ctx, `SELECT type,sql FROM sqlite_schema WHERE name=?`, table.name).Scan(&kind, &ddl)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return err
		}
		present++
		if kind != "table" || !ddl.Valid || !validateJobMetadataSchema(ddl.String, table.ddl) {
			report.issue("inconsistent_additive_schema", "", "", "", "", fmt.Sprintf("unexpected definition of %s", table.name))
		}
	}
	if present != 0 && present != len(group) {
		report.issue("inconsistent_additive_schema", "", "", "", "", fmt.Sprintf("incomplete schema group for %s", group[0].name))
	}
	return nil
}

func hasMigrationError(report *GoalMigrationReport, code string) bool {
	for _, issue := range report.Issues {
		if issue.Severity == "error" && issue.Code == code {
			return true
		}
	}
	return false
}

func inspectRetirementWaits(ctx context.Context, tx *sql.Tx, report *GoalMigrationReport) error {
	expected := make(map[migrationTarget]struct{})
	if err := migrationRows(ctx, tx, `SELECT w.tenant_id,w.job_id,w.wait_id,w.state,w.payload,j.job_id IS NOT NULL
		FROM jobdb_dependency_waits w LEFT JOIN jobdb_jobs j USING(tenant_id,job_id)
		ORDER BY w.tenant_id,w.job_id,w.wait_id`, func(rows *sql.Rows) error {
		var key jobdb.DependencyWaitKey
		var state jobdb.DependencyState
		var raw []byte
		var consumerExists bool
		if err := rows.Scan(&key.JobKey.TenantId, &key.JobKey.JobId, &key.WaitID, &state, &raw, &consumerExists); err != nil {
			return err
		}
		issue := func(code, message string) {
			report.issue(code, key.JobKey.TenantId, "", key.JobKey.JobId, key.WaitID, message)
		}
		var wait waitstate.Record
		if !utf8.Valid(raw) || json.Unmarshal(raw, &wait) != nil || wait.JobKey != key.JobKey || wait.WaitID != key.WaitID || wait.State != state || !consumerExists || len(wait.Dependencies) == 0 {
			issue("invalid_wait_payload", "wait identity, state, or consumer does not match stored facts")
			return nil
		}
		switch state {
		case jobdb.DependencyPending, jobdb.DependencySatisfied, jobdb.DependencyFailed, jobdb.DependencyCancelled, jobdb.DependencyTimedOut:
		default:
			issue("invalid_wait_state", "unrecognized recorded wait state")
		}
		dependencies := make([]jobdb.Dependency, 0, len(wait.Dependencies))
		pending := 0
		for _, dependency := range wait.Dependencies {
			dependencies = append(dependencies, jobdb.Dependency{Target: dependency.Target, Condition: dependency.Condition})
			if state == jobdb.DependencyPending && dependency.State != jobdb.DependencyPending && dependency.State != jobdb.DependencySatisfied {
				issue("inconsistent_wait_outcome", "pending wait has a terminal non-successful component")
			}
			if dependency.State == jobdb.DependencyPending {
				pending++
				if state != jobdb.DependencyPending {
					continue
				}
				kind, id := targetParts(dependency.Target)
				expected[migrationTarget{key: key, kind: kind, id: id}] = struct{}{}
				if kind == "goal" {
					issue("unresolved_goal_wait", "settle this goal-dependent wait on the old runtime before retiring goals")
				}
			}
		}
		if (state == jobdb.DependencyPending) != (pending > 0) {
			issue("inconsistent_wait_outcome", "pending wait and pending components disagree")
		}
		if !validateLegacyDependencies(dependencies) {
			issue("invalid_wait_dependencies", "wait has invalid stored dependency targets")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := migrationRows(ctx, tx, `SELECT tenant_id,job_id,wait_id,target_kind,target_id FROM jobdb_dependency_targets
		ORDER BY tenant_id,job_id,wait_id,target_kind,target_id`, func(rows *sql.Rows) error {
		var target migrationTarget
		key := &target.key
		if err := rows.Scan(&key.JobKey.TenantId, &key.JobKey.JobId, &key.WaitID, &target.kind, &target.id); err != nil {
			return err
		}
		if _, ok := expected[target]; !ok {
			report.issue("stale_target_index", key.JobKey.TenantId, "", key.JobKey.JobId, key.WaitID, "subscription has no pending dependency")
		}
		delete(expected, target)
		return nil
	}); err != nil {
		return err
	}
	for target := range expected {
		key := target.key
		report.issue("missing_target_index", key.JobKey.TenantId, "", key.JobKey.JobId, key.WaitID, "pending dependency has no subscription")
	}
	return migrationRows(ctx, tx, `SELECT j.tenant_id,j.job_id,j.dependency_wait_id FROM jobdb_jobs j
		LEFT JOIN jobdb_dependency_waits w ON w.tenant_id=j.tenant_id AND w.job_id=j.job_id AND w.wait_id=j.dependency_wait_id
		WHERE coalesce(j.dependency_wait_id,'')<>'' AND w.wait_id IS NULL`, func(rows *sql.Rows) error {
		var tenantID, jobID, waitID string
		if err := rows.Scan(&tenantID, &jobID, &waitID); err != nil {
			return err
		}
		report.issue("missing_active_wait", tenantID, "", jobID, waitID, "job references a missing wait")
		return nil
	})
}
