package sqlite

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/colony-2/jobdb/pkg/jobdb"
	"github.com/colony-2/jobdb/pkg/jobdb/celltest"
	"github.com/colony-2/jobdb/pkg/jobdb/internal/goalstate"
	"github.com/colony-2/jobdb/pkg/jobdb/runtimetest"
	"github.com/stretchr/testify/require"
)

func availabilityRangeRequest(id string, at *time.Time) jobdb.SubmitJobRequest {
	return jobdb.SubmitJobRequest{Job: jobdb.SubmitJob{TenantId: "tenant", Cell: "test", CellRepo: "example.test/test", JobID: id, JobType: "work", Data: jobdb.NewTaskDataOrPanic(nil), AvailableAt: at}}
}

func TestSubmissionAvailabilityRange(t *testing.T) {
	require.NoError(t, validateSubmissionAvailability(nil))
	for _, at := range []time.Time{submissionAvailabilityMin, submissionAvailabilityMax, time.Unix(0, 0), submissionAvailabilityMin.In(time.FixedZone("offset", 3600)), submissionAvailabilityMax.In(time.FixedZone("offset", -3600))} {
		require.NoError(t, validateSubmissionAvailability(&at))
		require.True(t, at.Equal(availabilityFromNS(at.UnixNano())))
	}
	for _, at := range []time.Time{submissionAvailabilityMin.Add(-time.Nanosecond), submissionAvailabilityMax.Add(time.Nanosecond), time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC), {}} {
		require.ErrorContains(t, validateSubmissionAvailability(&at), "availableAt")
	}
	require.True(t, timeFromNS(0).IsZero(), "unrelated timestamp sentinel must remain unchanged")
	require.True(t, time.Unix(0, 0).Equal(availabilityFromNS(0)))
}

func assertAvailabilityPublication(t *testing.T, rt *Runtime, id string, count int) {
	t.Helper()
	for _, table := range []string{"jobdb_jobs", "jobdb_job_preparations", "jobdb_dependency_waits", "jobdb_dependency_targets", "jobdb_goal_preparations", "jobdb_submission_receipts"} {
		var n int
		require.NoError(t, rt.db.QueryRow("SELECT count(*) FROM "+table+" WHERE tenant_id='tenant' AND job_id=?", id).Scan(&n))
		want := count
		if table == "jobdb_submission_receipts" || table == "jobdb_goal_preparations" || table == "jobdb_job_preparations" {
			want = 0
		}
		require.Equal(t, want, n, table)
	}

	var goals int
	require.NoError(t, rt.db.QueryRow(`SELECT count(*) FROM jobdb_jobs WHERE tenant_id='tenant' AND goal_origin=1`).Scan(&goals))
	require.Zero(t, goals, "fresh publications never allocate goals")
	var legacy int
	require.NoError(t, rt.db.QueryRow(`SELECT count(*) FROM sqlite_master WHERE name IN ('jobdb_goals','jobdb_goal_candidates')`).Scan(&legacy))
	require.Zero(t, legacy, "membership has no secondary storage")

}

func availabilityRangeProducer(t *testing.T, rt *Runtime, ctx context.Context, selected bool) (jobdb.JobHandle, jobdb.JobHandle) {
	t.Helper()
	p, err := celltest.Submit(rt, ctx, availabilityRangeRequest("producer", nil))
	require.NoError(t, err)
	if !selected {
		return p, p
	}
	require.NoError(t, rt.CancelJob(ctx, jobdb.CancelJobRequest{JobKey: p.JobKey}))
	blocker, err := celltest.Submit(rt, ctx, availabilityRangeRequest("dependency", nil))
	require.NoError(t, err)
	return p, blocker
}

func TestSubmissionAvailabilityInvalidPublicationAndRetry(t *testing.T) {
	for _, selected := range []bool{false, true} {
		for _, bad := range []time.Time{submissionAvailabilityMin.Add(-time.Nanosecond), submissionAvailabilityMax.Add(time.Nanosecond), time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC), {}} {
			t.Run(fmt.Sprintf("selected=%v/%s", selected, bad.Format(time.RFC3339Nano)), func(t *testing.T) {
				ctx := runtimetest.PrimaryGoalContext(context.Background())
				cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
				rt, err := NewFromConfig(ctx, cfg)
				require.NoError(t, err)
				defer func() { require.NoError(t, rt.Close(ctx)) }()
				_, dependency := availabilityRangeProducer(t, rt, ctx, selected)
				req := availabilityRangeRequest("consumer", &bad)
				req.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: dependency.JobKey.JobId}, Condition: jobdb.JobPrereqComplete}}
				if selected {
					req.Job.GoalID = "retired"
					before := compatibilitySnapshot(t, rt.db)
					handle, err := rt.SubmitJob(ctx, req)
					require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
					require.Empty(t, handle)
					require.Equal(t, before, compatibilitySnapshot(t, rt.db))
					req.Job.GoalID = ""
				}
				_, err = rt.SubmitJob(ctx, req)
				require.ErrorContains(t, err, "availableAt")
				assertAvailabilityPublication(t, rt, "consumer", 0)
				prep, err := goalstate.SubmitPreparation(ctx, req, "")
				require.NoError(t, err)
				_, err = rt.PrepareJob(ctx, prep)
				require.ErrorContains(t, err, "availableAt")
				assertAvailabilityPublication(t, rt, "consumer", 0)
				require.NoError(t, rt.Close(ctx))
				rt, err = NewFromConfig(ctx, cfg)
				require.NoError(t, err)
				assertAvailabilityPublication(t, rt, "consumer", 0)
				// Corrected retries publish once with the same normal identities.
				epoch := time.Unix(0, 0).UTC()
				req.Job.AvailableAt = &epoch
				h, err := rt.SubmitJob(ctx, req)
				require.NoError(t, err)
				again, err := rt.SubmitJob(ctx, req)
				require.NoError(t, err)
				require.Equal(t, h, again)
				assertAvailabilityPublication(t, rt, "consumer", 1)
				// Invalid retries must fail even against published rows/accepted receipts.
				req.Job.AvailableAt = &bad
				_, err = rt.SubmitJob(ctx, req)
				require.ErrorContains(t, err, "availableAt")
				invalidPrep, err := goalstate.SubmitPreparation(ctx, req, "")
				require.NoError(t, err)
				_, err = rt.PrepareJob(ctx, invalidPrep)
				require.ErrorContains(t, err, "availableAt")
				row, err := rt.loadJobRow(ctx, h.JobKey)
				require.NoError(t, err)
				require.Zero(t, row.availableAtNS)
				assertAvailabilityPublication(t, rt, "consumer", 1)
				// Insertion recovery cannot turn a representation error into success.
				err = rt.ensureSubmittedJobRecord(ctx, h.JobKey, req.Job.JobType, row.metadata, nil, jobPayload{}, "", &bad, nil)
				require.ErrorContains(t, err, "availableAt")
			})
		}
	}
}

func TestSubmissionAvailabilityEquivalentRetriesAndReopen(t *testing.T) {
	for _, selected := range []bool{false, true} {
		for _, at := range []time.Time{submissionAvailabilityMin, time.Unix(0, 0).UTC(), submissionAvailabilityMax} {
			t.Run(fmt.Sprintf("selected=%v/%s", selected, at.Format(time.RFC3339Nano)), func(t *testing.T) {
				ctx := runtimetest.PrimaryGoalContext(context.Background())
				cfg := Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")}
				rt, err := NewFromConfig(ctx, cfg)
				require.NoError(t, err)
				defer func() { require.NoError(t, rt.Close(ctx)) }()
				_, dependency := availabilityRangeProducer(t, rt, ctx, selected)
				req := availabilityRangeRequest("consumer", &at)
				req.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: dependency.JobKey.JobId}, Condition: jobdb.JobPrereqComplete}}
				if selected {
					req.Job.GoalID = "retired"
				}
				h, err := rt.SubmitJob(ctx, req)
				if selected {
					require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
					require.True(t, h.JobKey.IsZero())
					assertAvailabilityPublication(t, rt, "consumer", 0)
					return
				}
				require.NoError(t, err)
				for _, reopen := range []bool{false, true} {
					if reopen {
						require.NoError(t, rt.Close(ctx))
						rt, err = NewFromConfig(ctx, cfg)
						require.NoError(t, err)
					}
					for _, zone := range []*time.Location{time.UTC, time.FixedZone("offset", 3600)} {
						equiv := at.In(zone)
						req.Job.AvailableAt = &equiv
						again, err := rt.SubmitJob(ctx, req)
						require.NoError(t, err)
						require.Equal(t, h, again)
						rows, err := rt.ListJobs(ctx, jobdb.ListJobsRequest{TenantIds: []string{"tenant"}, JobKeys: []jobdb.JobKey{h.JobKey}})
						require.NoError(t, err)
						require.Len(t, rows.Jobs, 1)
						require.True(t, at.Equal(rows.Jobs[0].AvailableAt))
						row, err := rt.loadJobRow(ctx, h.JobKey)
						require.NoError(t, err)
						require.Equal(t, at.UnixNano(), row.availableAtNS)
						status, err := statusFromRow(ctx, rt.db, row, at.Add(-time.Nanosecond))
						require.NoError(t, err)
						require.Equal(t, jobdb.JobStatusPendingJobs, status)
					}
					assertAvailabilityPublication(t, rt, "consumer", 1)
				}
			})
		}
	}
}

func TestSubmissionAvailabilityStagedReconciliation(t *testing.T) {
	for _, selected := range []bool{false, true} {
		t.Run(fmt.Sprintf("selected=%v", selected), func(t *testing.T) {
			ctx := runtimetest.PrimaryGoalContext(context.Background())
			rt, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
			require.NoError(t, err)
			defer rt.Close(ctx)
			_, dependency := availabilityRangeProducer(t, rt, ctx, selected)
			at := time.Unix(0, 0).UTC()
			req := availabilityRangeRequest("consumer", &at)
			req.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: dependency.JobKey.JobId}, Condition: jobdb.JobPrereqComplete}}
			_, err = rt.db.Exec(`CREATE TRIGGER fail_enable BEFORE UPDATE OF creation_enabled ON jobdb_jobs WHEN NEW.job_id='consumer' AND NEW.creation_enabled=1 BEGIN SELECT RAISE(ABORT,'enable fault'); END`)
			require.NoError(t, err)
			_, err = rt.SubmitJob(ctx, req)
			require.ErrorContains(t, err, "enable fault")
			_, err = rt.db.Exec(`DROP TRIGGER fail_enable`)
			require.NoError(t, err)
			key := jobdb.JobKey{TenantId: "tenant", JobId: "consumer"}
			staged, err := readCreation(ctx, rt.db, key)
			require.NoError(t, err)
			require.False(t, staged.enabled)
			var rowID int64
			require.NoError(t, rt.db.QueryRow(`SELECT rowid FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='consumer'`).Scan(&rowID))
			var count int
			require.NoError(t, rt.db.QueryRow(`SELECT count(*) FROM jobdb_chapter_chapters WHERE story_id='consumer' AND ordinal=0`).Scan(&count))
			require.Equal(t, 1, count)
			before := compatibilitySnapshot(t, rt.db)
			if selected {
				obsolete := req
				obsolete.Job.GoalID = "retired"
				handle, err := rt.SubmitJob(ctx, obsolete)
				require.ErrorIs(t, err, jobdb.ErrPrimaryGoalSelectionUnsupported)
				require.Empty(t, handle)
				require.Equal(t, before, compatibilitySnapshot(t, rt.db))
			}
			bad := time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC)
			req.Job.AvailableAt = &bad
			_, err = rt.SubmitJob(ctx, req)
			require.ErrorContains(t, err, "availableAt")
			require.Equal(t, before, compatibilitySnapshot(t, rt.db))
			for _, table := range []string{"jobdb_enabled_jobs", "jobdb_dependency_waits", "jobdb_dependency_targets", "jobdb_submission_receipts"} {
				require.NoError(t, rt.db.QueryRow("SELECT count(*) FROM "+table+" WHERE tenant_id='tenant' AND job_id='consumer'").Scan(&count))
				require.Zero(t, count, table)
			}
			req.Job.AvailableAt = &at
			again, err := rt.SubmitJob(ctx, req)
			require.NoError(t, err)
			require.Equal(t, staged.handle, again)
			var enabledRowID int64
			require.NoError(t, rt.db.QueryRow(`SELECT rowid FROM jobdb_jobs WHERE tenant_id='tenant' AND job_id='consumer' AND creation_enabled=1`).Scan(&enabledRowID))
			require.Equal(t, rowID, enabledRowID)
			assertAvailabilityPublication(t, rt, "consumer", 1)
		})
	}
}

func TestSubmissionAvailabilityParentLeaseRejectsInvalid(t *testing.T) {
	ctx := celltest.Context(context.Background())
	rt, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	require.NoError(t, err)
	defer rt.Close(ctx)
	p, err := celltest.Submit(rt, ctx, availabilityRangeRequest("producer", nil))
	require.NoError(t, err)
	l, err := rt.GetJobLease(ctx, jobdb.GetJobLeaseRequest{JobKey: p.JobKey, WorkerID: "parent", Routes: []jobdb.Route{{JobType: "work"}}})
	require.NoError(t, err)
	require.NotNil(t, l)
	bad := time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC)
	req := availabilityRangeRequest("consumer", &bad)
	req.Job.Dependencies = []jobdb.Dependency{{Target: jobdb.DependencyTarget{JobID: p.JobKey.JobId}, Condition: jobdb.JobPrereqComplete}}
	_, err = l.SubmitJob(ctx, req)
	require.ErrorContains(t, err, "availableAt")
	assertAvailabilityPublication(t, rt, "consumer", 0)
}

func TestSubmissionAvailabilityEpochEligibility(t *testing.T) {
	ctx := celltest.Context(context.Background())
	rt, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	require.NoError(t, err)
	defer rt.Close(ctx)
	epoch := time.Unix(0, 0).UTC()
	h, err := celltest.Submit(rt, ctx, availabilityRangeRequest("epoch", &epoch))
	require.NoError(t, err)
	row, err := rt.loadJobRow(ctx, h.JobKey)
	require.NoError(t, err)
	require.Zero(t, row.availableAtNS)
	for _, offset := range []time.Duration{-time.Nanosecond, 0, time.Nanosecond} {
		status, err := statusFromRow(ctx, rt.db, row, epoch.Add(offset))
		require.NoError(t, err)
		want := jobdb.JobStatusReady
		if offset < 0 {
			want = jobdb.JobStatusAwaitingFuture
		}
		require.Equal(t, want, status)
	}
	run, err := jobdb.GetJobRun(ctx, rt, jobdb.GetJobRunRequest{JobKey: h.JobKey})
	require.NoError(t, err)
	require.True(t, epoch.Equal(run.Job.AvailableAt))
	require.True(t, timeFromNS(0).IsZero())
}

func TestSubmissionAvailabilityOldTimezoneReceipt(t *testing.T) {
	ctx := runtimetest.PrimaryGoalContext(context.Background())
	rt, err := NewFromConfig(ctx, Config{Projects: celltest.UnrestrictedProjects{}, DBPath: filepath.Join(t.TempDir(), "jobs.db")})
	require.NoError(t, err)
	defer rt.Close(ctx)
	_, err = celltest.Submit(rt, ctx, availabilityRangeRequest("producer", nil))
	require.NoError(t, err)
	at := time.Unix(0, 123456789).In(time.FixedZone("offset", 3600))
	req := availabilityRangeRequest("consumer", &at)
	h, err := rt.SubmitJob(ctx, req)
	require.NoError(t, err)
	old, err := goalstate.SubmitPreparation(ctx, req, "")
	require.NoError(t, err)
	_, err = rt.db.Exec("UPDATE jobdb_goal_preparations SET descriptor=? WHERE tenant_id='tenant' AND job_id='consumer'", old.Descriptor)
	require.NoError(t, err)
	utc := at.UTC()
	req.Job.AvailableAt = &utc
	again, err := rt.SubmitJob(ctx, req)
	require.NoError(t, err)
	require.Equal(t, h, again)
}
