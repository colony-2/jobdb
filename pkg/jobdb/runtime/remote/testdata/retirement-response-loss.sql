-- Captured using retirement_capture.go on JobDB 96420cb21738e6702dca0b9d8afb622733a23a4e.
PRAGMA user_version=15;
PRAGMA foreign_keys=OFF;
BEGIN TRANSACTION;
CREATE TABLE jobdb_jobs (
	tenant_id TEXT NOT NULL,
	job_id TEXT NOT NULL,
 goal_id TEXT NOT NULL,
 cell_id TEXT NOT NULL,
 cell_name TEXT NOT NULL,
 cell_repo TEXT NOT NULL,
 dependency_wait_id TEXT NOT NULL DEFAULT '',
	job_type TEXT NOT NULL,
	route_job_type TEXT NOT NULL,
 route_task_type TEXT NOT NULL DEFAULT '',
	payload BLOB NOT NULL DEFAULT x'',
 client_payload BLOB,
 client_payload_revision INTEGER NOT NULL DEFAULT 0,
 initial_payload_digest TEXT NOT NULL,
	metadata BLOB,
	parent_job_id TEXT,
	wait_for BLOB NOT NULL DEFAULT x'',
	available_at_ns INTEGER NOT NULL,
	wait_deadline_ns INTEGER,
	created_at_ns INTEGER NOT NULL,
	updated_at_ns INTEGER NOT NULL,
	archived_at_ns INTEGER,
	hidden_at_ns INTEGER,
	cancel_requested INTEGER NOT NULL DEFAULT 0 CHECK (cancel_requested IN (0, 1)),
	completion_status TEXT,
	completion_detail TEXT,
	consecutive_expirations INTEGER NOT NULL DEFAULT 0,
	lease_id TEXT,
	lease_worker_id TEXT,
	lease_expires_at_ns INTEGER,
	alternate_job_type TEXT,
 alternate_task_type TEXT,
	alternate_at_ns INTEGER,
 append_key TEXT,
 append_gen INTEGER,
 record_kind TEXT NOT NULL DEFAULT 'EXECUTION' CHECK(record_kind IN ('EXECUTION','GOAL_FAILURE','MIGRATED_GOAL_FAILURE')),
 goal_origin INTEGER NOT NULL DEFAULT 0 CHECK(goal_origin IN (0,1)),
 goal_closure_state TEXT,
 goal_closed_at_ns INTEGER,
 goal_winner_job_id TEXT,
 goal_closure_origin TEXT,
 goal_failure BLOB, crash_budget_remaining INTEGER NOT NULL DEFAULT 5 CHECK(typeof(crash_budget_remaining)='integer' AND crash_budget_remaining>=0), resource_not_before_ns INTEGER, resource_resume BLOB, last_lease_updated_at_ns INTEGER,
 CHECK(
  (goal_closure_state IS NULL AND goal_closed_at_ns IS NULL AND goal_winner_job_id IS NULL AND goal_closure_origin IS NULL)
  OR (goal_closure_state IS NOT NULL AND goal_closure_state='SUCCEEDED' AND goal_closed_at_ns IS NOT NULL AND goal_winner_job_id IS NOT NULL
      AND goal_closure_origin IS NOT NULL AND goal_closure_origin IN ('native','migrated') AND record_kind='EXECUTION')
  OR (goal_closure_state IS NOT NULL AND goal_closure_state='FAILED' AND goal_closed_at_ns IS NOT NULL AND goal_winner_job_id IS NULL
      AND goal_closure_origin IS NOT NULL AND goal_closure_origin IN ('native','migrated')
      AND record_kind IN ('GOAL_FAILURE','MIGRATED_GOAL_FAILURE'))
 ),
 CHECK(goal_origin=0 OR record_kind='EXECUTION'),
 CHECK((record_kind='EXECUTION' AND goal_failure IS NULL)
  OR (record_kind IN ('GOAL_FAILURE','MIGRATED_GOAL_FAILURE') AND goal_failure IS NOT NULL
      AND job_type='jobdb.goal_failure' AND archived_at_ns IS NOT NULL AND completion_status IS NOT NULL
      AND completion_status='failed' AND completion_detail IS NOT NULL
      AND route_job_type='' AND route_task_type='' AND dependency_wait_id=''
      AND lease_id IS NULL AND lease_worker_id IS NULL AND lease_expires_at_ns IS NULL
      AND wait_deadline_ns IS NULL AND alternate_job_type IS NULL AND alternate_task_type IS NULL
      AND alternate_at_ns IS NULL AND cancel_requested=0 AND parent_job_id IS NULL
      AND length(payload)=0 AND length(wait_for)=0 AND client_payload IS NULL AND metadata IS NULL)),
 FOREIGN KEY(tenant_id,goal_winner_job_id) REFERENCES jobdb_jobs(tenant_id,job_id),
	PRIMARY KEY (tenant_id, job_id),
 FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id)
);
INSERT INTO jobdb_jobs VALUES('tenant','ordinary-destination','3Mt0RIXBCiRCyd91mG8WilBKGzN','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','','work','work','',X'0a0d0a0b11000000000000f03f2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',NULL,NULL,X'',1735783445000000000,NULL,1796154546259764157,1796154546259764157,NULL,NULL,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,NULL);
INSERT INTO jobdb_jobs VALUES('tenant','restart-destination','3Mt0RFOAkG2RJ4YO4lMsMBbxp9g','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','','work','work','',X'0a0d0a0b11000000000000f03f2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',NULL,NULL,X'',1796154546261909265,NULL,1796154546261909265,1796154546261909265,NULL,NULL,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,NULL);
INSERT INTO jobdb_jobs VALUES('tenant','C23Mt0RJMxx8ahiG7yWVE2THbc6In','3Mt0RFvz5an0e2dgfRT9III6mWO','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','','work','work','',X'0a0d0a0b11000000000000f03f2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',NULL,NULL,X'',1796154546263701093,NULL,1796154546263701093,1796154546263701093,NULL,NULL,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,NULL);
CREATE TABLE jobdb_schemas (
	tenant_id TEXT NOT NULL,
	schema_hash TEXT NOT NULL,
	schema_json BLOB NOT NULL,
	state TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	archived_at_ns INTEGER,
	PRIMARY KEY (tenant_id, schema_hash)
);
CREATE TABLE jobdb_cells(tenant_id TEXT NOT NULL,cell_id TEXT NOT NULL,name TEXT NOT NULL,repo TEXT NOT NULL,description TEXT NOT NULL,metadata BLOB NOT NULL,state TEXT NOT NULL CHECK(state IN ('ACTIVE','RETIRED')),revision TEXT NOT NULL,created_at_ns INTEGER NOT NULL,updated_at_ns INTEGER NOT NULL,retired_at_ns INTEGER,PRIMARY KEY(tenant_id,cell_id),UNIQUE(tenant_id,name),UNIQUE(tenant_id,repo));
INSERT INTO jobdb_cells VALUES('tenant','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','',X'7b7d','ACTIVE','3Mt0RF9VYJ8s2rHMsn4hCPxKmy9',1796154546257554292,1796154546257554292,NULL);
CREATE TABLE jobdb_cell_names(tenant_id TEXT NOT NULL,name TEXT NOT NULL,cell_id TEXT NOT NULL,PRIMARY KEY(tenant_id,name),FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id));
INSERT INTO jobdb_cell_names VALUES('tenant','work','3Mt0RKj5mqxH8kGoK0KAMfxeW4B');
CREATE TABLE jobdb_cell_catalog(tenant_id TEXT PRIMARY KEY,cursor_key BLOB NOT NULL);
INSERT INTO jobdb_cell_catalog VALUES('tenant',X'4902cf674683189dd9506b55682491201010aa6f554a945d06c74a81118bbb76');
CREATE TABLE jobdb_cell_requests(tenant_id TEXT NOT NULL,principal TEXT NOT NULL,request_id TEXT NOT NULL,descriptor TEXT NOT NULL,cell_id TEXT NOT NULL,name TEXT NOT NULL,repo TEXT NOT NULL,description TEXT NOT NULL,metadata BLOB NOT NULL,revision TEXT NOT NULL,created_at_ns INTEGER NOT NULL,PRIMARY KEY(tenant_id,principal,request_id),FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id));
CREATE TABLE jobdb_dependency_waits(tenant_id TEXT NOT NULL,job_id TEXT NOT NULL,wait_id TEXT NOT NULL,state TEXT NOT NULL,payload BLOB NOT NULL,PRIMARY KEY(tenant_id,job_id,wait_id));
CREATE TABLE jobdb_dependency_targets(tenant_id TEXT NOT NULL,job_id TEXT NOT NULL,wait_id TEXT NOT NULL,target_kind TEXT NOT NULL,target_id TEXT NOT NULL,PRIMARY KEY(tenant_id,job_id,wait_id,target_kind,target_id));
CREATE TABLE jobdb_goal_preparations(tenant_id TEXT NOT NULL,job_id TEXT NOT NULL,request_id TEXT,goal_id TEXT NOT NULL,share_goal INTEGER NOT NULL,descriptor BLOB NOT NULL,requested_cell TEXT NOT NULL,requested_repo TEXT NOT NULL,cell_id TEXT NOT NULL,cell_name TEXT NOT NULL,cell_repo TEXT NOT NULL,parent_job_id TEXT NOT NULL,prior_job_id TEXT NOT NULL,dependencies BLOB NOT NULL,PRIMARY KEY(tenant_id,job_id),UNIQUE(tenant_id,request_id),FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id));
INSERT INTO jobdb_goal_preparations VALUES('tenant','ordinary-destination',NULL,'3Mt0RIXBCiRCyd91mG8WilBKGzN',0,'{"Data":"b1f7c13da07c31f3b3a621c058daeeb92fcfa90ad9bffbc3511ee78275658127","Job":{"AvailableAt":"2025-01-02T02:04:05Z","Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Data":null,"Dependencies":null,"JobID":"","JobType":"work","Metadata":null,"Prerequisites":null,"RunPolicy":{"InvocationTimeout":null,"Retry":{"BackoffCoefficient":0,"InitialInterval":0,"MaximumAttempts":0,"MaximumInterval":0,"NonRetryableErrorTypes":null},"TotalTimeout":null},"Schema":null,"TenantId":"tenant"},"Kind":"submit","Parent":""}','work','example.test/work','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','','',X'6e756c6c');
INSERT INTO jobdb_goal_preparations VALUES('tenant','restart-destination',NULL,'3Mt0RFOAkG2RJ4YO4lMsMBbxp9g',0,'{"Input":"","Job":{"Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Dependencies":null,"ExecutionRestart":null,"ExtraTaskInput":null,"ExtraTaskOutput":null,"JobID":"","LastStepToKeep":0,"Prerequisites":null,"PriorJobKey":{"jobId":"ordinary-destination","tenantId":"tenant"},"Schema":null,"ShareGoal":false},"Kind":"restart","Output":"","Parent":""}','work','','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','','ordinary-destination',X'6e756c6c');
INSERT INTO jobdb_goal_preparations VALUES('tenant','C23Mt0RJMxx8ahiG7yWVE2THbc6In','retained-request','3Mt0RFvz5an0e2dgfRT9III6mWO',0,'{"Input":"","Job":{"Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Dependencies":null,"ExecutionRestart":null,"ExtraTaskInput":null,"ExtraTaskOutput":null,"JobID":"","LastStepToKeep":0,"Prerequisites":null,"PriorJobKey":{"jobId":"restart-destination","tenantId":"tenant"},"Schema":null,"ShareGoal":false},"Kind":"restart","Output":"","Parent":""}','work','','3Mt0RKj5mqxH8kGoK0KAMfxeW4B','work','example.test/work','','restart-destination',X'6e756c6c');
CREATE TABLE jobdb_lease_events (
 event_id INTEGER PRIMARY KEY AUTOINCREMENT,
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL,
 event_type TEXT NOT NULL CHECK(event_type IN ('lease_acquired','lease_renewed')),
 occurred_at_ns INTEGER NOT NULL,
 cell_id TEXT NOT NULL,cell_name TEXT NOT NULL,cell_repo TEXT NOT NULL,
 goal_id TEXT NOT NULL,job_type TEXT NOT NULL,
 route_job_type TEXT NOT NULL,route_task_type TEXT NOT NULL,
 lease_id TEXT NOT NULL,worker_id TEXT NOT NULL,lease_expires_at_ns INTEGER NOT NULL,
 previous_lease_expires_at_ns INTEGER,acquisition_source TEXT,previous_lease_id TEXT,
 CHECK ((event_type='lease_acquired' AND acquisition_source IS NOT NULL AND acquisition_source IN ('poll','targeted','task_completion','append') AND previous_lease_expires_at_ns IS NULL)
 OR (event_type='lease_renewed' AND previous_lease_expires_at_ns IS NOT NULL AND acquisition_source IS NULL AND previous_lease_id IS NULL))
);
CREATE TABLE jobdb_submission_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL,
 descriptor BLOB NOT NULL, requested_cell TEXT NOT NULL,
 goal_id TEXT NOT NULL, cell_id TEXT NOT NULL, cell_name TEXT NOT NULL, cell_repo TEXT NOT NULL,
 PRIMARY KEY(tenant_id,job_id)
);
CREATE TABLE jobdb_resource_sequences (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, invocation TEXT NOT NULL, attempt INTEGER NOT NULL, reason TEXT NOT NULL,
 count INTEGER NOT NULL CHECK(count>0), policy BLOB NOT NULL, allowance INTEGER NOT NULL CHECK(allowance>0),
 PRIMARY KEY(tenant_id,job_id,invocation,attempt,reason),
 FOREIGN KEY(tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
);
CREATE TABLE jobdb_resource_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, lease_id TEXT NOT NULL, worker_id TEXT NOT NULL, request_id TEXT NOT NULL,
 request BLOB NOT NULL, receipt BLOB NOT NULL,
 PRIMARY KEY(tenant_id,job_id,lease_id,request_id),
 FOREIGN KEY(tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
);
CREATE TABLE jobdb_extended_job_metadata(
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, key TEXT NOT NULL,
 version INTEGER NOT NULL CHECK(version > 0), value BLOB,
 PRIMARY KEY(tenant_id,job_id,key),
 FOREIGN KEY(tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
);
CREATE TABLE jobdb_extended_job_metadata_events(
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, key TEXT NOT NULL,
 version INTEGER NOT NULL CHECK(version > 0), value BLOB,
 PRIMARY KEY(tenant_id,job_id,key,version),
 FOREIGN KEY(tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
);
CREATE TABLE jobdb_cell_configuration (
 tenant_id TEXT NOT NULL, cell_id TEXT NOT NULL, snapshot BLOB NOT NULL,
 PRIMARY KEY (tenant_id,cell_id),
 FOREIGN KEY (tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id)
);
CREATE TABLE jobdb_superseded (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, replacement_id TEXT NOT NULL,
 PRIMARY KEY(tenant_id, job_id)
);
CREATE TABLE jobdb_handoff_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, request_id TEXT,
 previous_id TEXT NOT NULL, principal TEXT NOT NULL, outcome TEXT NOT NULL DEFAULT '',
 PRIMARY KEY(tenant_id, job_id), UNIQUE(tenant_id, request_id)
);
CREATE TABLE jobdb_chapter_stories (
	anthology_id TEXT NOT NULL,
	story_id TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	updated_at_ns INTEGER NOT NULL,
	finalized INTEGER NOT NULL DEFAULT 0 CHECK (finalized IN (0, 1)),
	deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
	deleted_at_ns INTEGER,
	base_anthology_id TEXT,
	base_story_id TEXT,
	base_fork_ordinal INTEGER,
	chapter_count INTEGER NOT NULL DEFAULT 0 CHECK (chapter_count >= 0),
	latest_ordinal INTEGER NOT NULL DEFAULT -1 CHECK (latest_ordinal >= -1),
	CHECK (
		(base_anthology_id IS NULL AND base_story_id IS NULL AND base_fork_ordinal IS NULL)
		OR (base_anthology_id IS NOT NULL AND base_story_id IS NOT NULL AND base_fork_ordinal >= 0)
	),
	PRIMARY KEY (anthology_id, story_id)
);
INSERT INTO jobdb_chapter_stories VALUES('tenant','ordinary-destination',1796154546259388784,1796154546259388784,0,0,NULL,NULL,NULL,NULL,1,0);
INSERT INTO jobdb_chapter_stories VALUES('tenant','restart-destination',1796154546261866531,1796154546261866531,0,0,NULL,'tenant','ordinary-destination',0,1,0);
INSERT INTO jobdb_chapter_stories VALUES('tenant','C23Mt0RJMxx8ahiG7yWVE2THbc6In',1796154546263659570,1796154546263659570,0,0,NULL,'tenant','restart-destination',0,1,0);
CREATE TABLE jobdb_chapter_chapters (
	anthology_id TEXT NOT NULL,
	story_id TEXT NOT NULL,
	ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
	body BLOB NOT NULL,
	created_at_ns INTEGER NOT NULL,
	PRIMARY KEY (anthology_id, story_id, ordinal),
	FOREIGN KEY (anthology_id, story_id)
		REFERENCES jobdb_chapter_stories(anthology_id, story_id)
		ON DELETE CASCADE
);
INSERT INTO jobdb_chapter_chapters VALUES('tenant','ordinary-destination',0,X'08001204776f726b1a2e6532303161363035353566323a38303532382d334d7430524b615441596a5731474f636c576a4777356c41453145220b08b2c9bcd806108f88c27b3a4066306162353462623138356238636438636466353738303131626630626663636461336434333935633232623138636264393864646339383235643237366361420050015800680082010d0a0b11000000000000f03f200192014035616433383330346235333563323938376462643234363537633161313162383834393834666636303064396633383964656230643465363334666565373932a00102f2010e0a0c0a0a226f726967696e616c22',1796154546259388784);
CREATE TABLE jobdb_chapter_artifacts (
	anthology_id TEXT NOT NULL,
	story_id TEXT NOT NULL,
	ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
	position INTEGER NOT NULL CHECK (position >= 0),
	id TEXT NOT NULL,
	name TEXT NOT NULL,
	content_type TEXT NOT NULL,
	size_bytes INTEGER NOT NULL CHECK (size_bytes >= 0),
	sha256 TEXT NOT NULL,
	inline_data BLOB,
	blob_path TEXT,
	PRIMARY KEY (anthology_id, story_id, ordinal, position),
	FOREIGN KEY (anthology_id, story_id, ordinal)
		REFERENCES jobdb_chapter_chapters(anthology_id, story_id, ordinal)
		ON DELETE CASCADE,
	CHECK (
		(inline_data IS NOT NULL AND blob_path IS NULL)
		OR (inline_data IS NULL AND blob_path IS NOT NULL)
		OR (inline_data IS NULL AND blob_path IS NULL)
	)
);
INSERT INTO jobdb_chapter_artifacts VALUES('tenant','ordinary-destination',0,0,'0f56180c-515f-4fcf-907e-8b43ca67484c','retained.bin','application/octet-stream',22,'9efa9643d52ff4987a74119dc14589c0910ae0684d919b5a252bc9cb9f58ebd4',X'6f6c642d726573706f6e736520617274696661637400',NULL);
CREATE TABLE jobdb_configuration (tenant_id TEXT PRIMARY KEY, snapshot BLOB NOT NULL);
DELETE FROM sqlite_sequence;
CREATE TRIGGER jobdb_jobs_identity_immutable BEFORE UPDATE ON jobdb_jobs
WHEN NEW.tenant_id IS NOT OLD.tenant_id OR NEW.job_id IS NOT OLD.job_id OR NEW.goal_id IS NOT OLD.goal_id
 OR NEW.cell_id IS NOT OLD.cell_id OR NEW.cell_name IS NOT OLD.cell_name OR NEW.cell_repo IS NOT OLD.cell_repo
 OR NEW.created_at_ns IS NOT OLD.created_at_ns OR NEW.record_kind IS NOT OLD.record_kind
 OR NEW.goal_failure IS NOT OLD.goal_failure
BEGIN SELECT RAISE(ABORT,'retained job identity and protected snapshot are immutable'); END;
CREATE TRIGGER jobdb_jobs_goal_facts_immutable BEFORE UPDATE ON jobdb_jobs
WHEN (OLD.goal_origin=1 AND NEW.goal_origin IS NOT OLD.goal_origin)
 OR (OLD.goal_closure_state IS NOT NULL AND
     (NEW.goal_closure_state IS NOT OLD.goal_closure_state OR NEW.goal_closed_at_ns IS NOT OLD.goal_closed_at_ns
      OR NEW.goal_winner_job_id IS NOT OLD.goal_winner_job_id OR NEW.goal_closure_origin IS NOT OLD.goal_closure_origin))
 OR (OLD.record_kind<>'EXECUTION' AND
     (NEW.archived_at_ns IS NOT OLD.archived_at_ns OR NEW.completion_status IS NOT OLD.completion_status
      OR NEW.completion_detail IS NOT OLD.completion_detail))
BEGIN SELECT RAISE(ABORT,'retained goal facts are immutable'); END;
CREATE TRIGGER jobdb_jobs_goal_facts_retained BEFORE DELETE ON jobdb_jobs
WHEN OLD.goal_origin=1 OR OLD.goal_closure_state IS NOT NULL OR OLD.record_kind<>'EXECUTION'
BEGIN SELECT RAISE(ABORT,'goal origin and closure jobs must be retained'); END;
CREATE TRIGGER jobdb_resource_cleanup AFTER DELETE ON jobdb_jobs BEGIN
 DELETE FROM jobdb_resource_sequences WHERE tenant_id=OLD.tenant_id AND job_id=OLD.job_id;
 DELETE FROM jobdb_resource_receipts WHERE tenant_id=OLD.tenant_id AND job_id=OLD.job_id;
END;
CREATE INDEX jobdb_jobs_poll_idx
	ON jobdb_jobs (archived_at_ns, tenant_id, route_job_type, route_task_type, available_at_ns, created_at_ns);
CREATE INDEX jobdb_jobs_list_idx
	ON jobdb_jobs (tenant_id, created_at_ns DESC, job_id DESC);
CREATE INDEX jobdb_schemas_list_idx
	ON jobdb_schemas (tenant_id, state, created_at_ns DESC, schema_hash ASC);
CREATE INDEX jobdb_jobs_cell_idx ON jobdb_jobs(tenant_id,cell_id,job_id);
CREATE INDEX jobdb_jobs_goal_idx ON jobdb_jobs(tenant_id,goal_id,job_id);
CREATE INDEX jobdb_dependency_targets_lookup ON jobdb_dependency_targets(tenant_id,target_kind,target_id);
CREATE INDEX jobdb_preparations_cell_idx ON jobdb_goal_preparations(tenant_id,cell_id);
CREATE INDEX jobdb_jobs_type_goal_idx ON jobdb_jobs(tenant_id,job_type,goal_id,job_id);
CREATE INDEX jobdb_dependency_targets_discovery_idx ON jobdb_dependency_targets(tenant_id,target_kind,target_id,job_id,wait_id);
CREATE INDEX jobdb_dependency_waits_state_idx ON jobdb_dependency_waits(tenant_id,job_id,state,wait_id);
CREATE UNIQUE INDEX jobdb_jobs_goal_origin_unique ON jobdb_jobs(tenant_id,goal_id) WHERE goal_origin=1;
CREATE UNIQUE INDEX jobdb_jobs_goal_closure_unique ON jobdb_jobs(tenant_id,goal_id) WHERE goal_closure_state IS NOT NULL;
CREATE INDEX jobdb_jobs_goal_active_idx ON jobdb_jobs(tenant_id,goal_id,job_id) WHERE archived_at_ns IS NULL;
CREATE INDEX jobdb_jobs_goal_origin_cell_idx ON jobdb_jobs(tenant_id,cell_id,goal_id) WHERE goal_origin=1;
CREATE INDEX jobdb_jobs_goal_origin_created_idx ON jobdb_jobs(tenant_id,created_at_ns,goal_id) WHERE goal_origin=1;
CREATE INDEX jobdb_jobs_goal_closure_state_idx ON jobdb_jobs(tenant_id,goal_closure_state,goal_id) WHERE goal_closure_state IS NOT NULL;
CREATE INDEX jobdb_jobs_goal_closure_time_idx ON jobdb_jobs(tenant_id,goal_closed_at_ns,goal_id) WHERE goal_closure_state IS NOT NULL;
CREATE UNIQUE INDEX jobdb_jobs_append_idx ON jobdb_jobs(tenant_id,cell_id,job_type,append_key,append_gen) WHERE append_key IS NOT NULL;
CREATE UNIQUE INDEX jobdb_lease_events_acquired_unique ON jobdb_lease_events(tenant_id,job_id,lease_id) WHERE event_type='lease_acquired';
CREATE INDEX jobdb_lease_events_time_idx ON jobdb_lease_events(tenant_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_job_id_idx ON jobdb_lease_events(tenant_id,job_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_cell_id_idx ON jobdb_lease_events(tenant_id,cell_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_goal_id_idx ON jobdb_lease_events(tenant_id,goal_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_worker_id_idx ON jobdb_lease_events(tenant_id,worker_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_lease_id_idx ON jobdb_lease_events(tenant_id,lease_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_event_type_idx ON jobdb_lease_events(tenant_id,event_type,occurred_at_ns DESC,event_id DESC);
CREATE INDEX idx_jobdb_chapter_stories_anthology_story
ON jobdb_chapter_stories(anthology_id, story_id);
CREATE INDEX idx_jobdb_chapter_chapters_story_ordinal
ON jobdb_chapter_chapters(anthology_id, story_id, ordinal);
COMMIT;
