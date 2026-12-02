-- Captured from 96420cb21738e6702dca0b9d8afb622733a23a4e: a → b → c, with b submitted by the lease on parent.
BEGIN TRANSACTION;
CREATE TABLE jobdb_cell_catalog(tenant_id TEXT PRIMARY KEY,cursor_key BLOB NOT NULL);
INSERT INTO "jobdb_cell_catalog" VALUES('tenant',X'F6AD4FB6E682E7A69AC0992CB86F84F5AFE9DDF74D718E5E8F7AB0F04B36D48E');
CREATE TABLE jobdb_cell_configuration (
 tenant_id TEXT NOT NULL, cell_id TEXT NOT NULL, snapshot BLOB NOT NULL,
 PRIMARY KEY (tenant_id,cell_id),
 FOREIGN KEY (tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id)
);
CREATE TABLE jobdb_cell_names(tenant_id TEXT NOT NULL,name TEXT NOT NULL,cell_id TEXT NOT NULL,PRIMARY KEY(tenant_id,name),FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id));
INSERT INTO "jobdb_cell_names" VALUES('tenant','test','3MsuXmehA73DtWlKsTVxWt4QkFs');
CREATE TABLE jobdb_cell_requests(tenant_id TEXT NOT NULL,principal TEXT NOT NULL,request_id TEXT NOT NULL,descriptor TEXT NOT NULL,cell_id TEXT NOT NULL,name TEXT NOT NULL,repo TEXT NOT NULL,description TEXT NOT NULL,metadata BLOB NOT NULL,revision TEXT NOT NULL,created_at_ns INTEGER NOT NULL,PRIMARY KEY(tenant_id,principal,request_id),FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id));
CREATE TABLE jobdb_cells(tenant_id TEXT NOT NULL,cell_id TEXT NOT NULL,name TEXT NOT NULL,repo TEXT NOT NULL,description TEXT NOT NULL,metadata BLOB NOT NULL,state TEXT NOT NULL CHECK(state IN ('ACTIVE','RETIRED')),revision TEXT NOT NULL,created_at_ns INTEGER NOT NULL,updated_at_ns INTEGER NOT NULL,retired_at_ns INTEGER,PRIMARY KEY(tenant_id,cell_id),UNIQUE(tenant_id,name),UNIQUE(tenant_id,repo));
INSERT INTO "jobdb_cells" VALUES('tenant','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','',X'7B7D','ACTIVE','3MsuXj6gOMaKyyTxoUrATj4Cyl9',1796151637419270965,1796151637419270965,NULL);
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
INSERT INTO "jobdb_chapter_artifacts" VALUES('tenant','a',0,0,'30df376c-8017-4a84-89e5-c9b64db31164','a.bin','application/octet-stream',8,'ca67bd59cc4116ac80db5f64cbf4747f26ba929c85e8cc689a6123368d08719b',X'72657461696E6564',NULL);
INSERT INTO "jobdb_chapter_artifacts" VALUES('tenant','parent',0,0,'b71856c0-b6b2-416c-b995-99d30271bbc6','a.bin','application/octet-stream',8,'ca67bd59cc4116ac80db5f64cbf4747f26ba929c85e8cc689a6123368d08719b',X'72657461696E6564',NULL);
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
INSERT INTO "jobdb_chapter_chapters" VALUES('tenant','a',0,X'08001204776F726B1A2E6532303161363035353566323A35313032382D334D7375586D7666475055584E59794D4A52664F583178316E5A57220C08D5B2BCD80610F8BEA4C8013A4066613736333931646638613832623365346661323561316463333630303861313332313435633330356239353735366262363865343436646339316333313731420050015800680082010D0A0B11000000000000F03F200192014035616433383330346235333563323938376462643234363537633161313162383834393834666636303064396633383964656230643465363334666565373932A00102F2010A0A080A06227365656422',1796151637420467810);
INSERT INTO "jobdb_chapter_chapters" VALUES('tenant','parent',0,X'08001204776F726B1A2E6532303161363035353566323A35313032382D334D7375586D7666475055584E59794D4A52664F583178316E5A57220C08D5B2BCD80610A3BAA4C9013A4066613736333931646638613832623365346661323561316463333630303861313332313435633330356239353735366262363865343436646339316333313731420050015800680082010D0A0B11000000000000F03F200192014035616433383330346235333563323938376462643234363537633161313162383834393834666636303064396633383964656230643465363334666565373932A00102F2010A0A080A06227365656422',1796151637422169953);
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
INSERT INTO "jobdb_chapter_stories" VALUES('tenant','a',1796151637420467810,1796151637420467810,0,0,NULL,NULL,NULL,NULL,1,0);
INSERT INTO "jobdb_chapter_stories" VALUES('tenant','parent',1796151637422169953,1796151637422169953,0,0,NULL,NULL,NULL,NULL,1,0);
INSERT INTO "jobdb_chapter_stories" VALUES('tenant','b',1796151637424346768,1796151637424346768,0,0,NULL,'tenant','a',0,1,0);
INSERT INTO "jobdb_chapter_stories" VALUES('tenant','c',1796151637425801981,1796151637425801981,0,0,NULL,'tenant','b',0,1,0);
CREATE TABLE jobdb_configuration (tenant_id TEXT PRIMARY KEY, snapshot BLOB NOT NULL);
CREATE TABLE jobdb_dependency_targets(tenant_id TEXT NOT NULL,job_id TEXT NOT NULL,wait_id TEXT NOT NULL,target_kind TEXT NOT NULL,target_id TEXT NOT NULL,PRIMARY KEY(tenant_id,job_id,wait_id,target_kind,target_id));
CREATE TABLE jobdb_dependency_waits(tenant_id TEXT NOT NULL,job_id TEXT NOT NULL,wait_id TEXT NOT NULL,state TEXT NOT NULL,payload BLOB NOT NULL,PRIMARY KEY(tenant_id,job_id,wait_id));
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
CREATE TABLE jobdb_goal_preparations(tenant_id TEXT NOT NULL,job_id TEXT NOT NULL,request_id TEXT,goal_id TEXT NOT NULL,share_goal INTEGER NOT NULL,descriptor BLOB NOT NULL,requested_cell TEXT NOT NULL,requested_repo TEXT NOT NULL,cell_id TEXT NOT NULL,cell_name TEXT NOT NULL,cell_repo TEXT NOT NULL,parent_job_id TEXT NOT NULL,prior_job_id TEXT NOT NULL,dependencies BLOB NOT NULL,PRIMARY KEY(tenant_id,job_id),UNIQUE(tenant_id,request_id),FOREIGN KEY(tenant_id,cell_id) REFERENCES jobdb_cells(tenant_id,cell_id));
INSERT INTO "jobdb_goal_preparations" VALUES('tenant','a',NULL,'3MsuXmftBZpToPjZgnxMTtr8fC2',0,'{"Data":"0c4343b582389baf9120f3b73ebb37205675e0b5a5317b61a2c365e0d1f94c5e","Job":{"AvailableAt":null,"Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Data":null,"Dependencies":null,"JobID":"","JobType":"work","Metadata":null,"Prerequisites":null,"RunPolicy":{"InvocationTimeout":null,"Retry":{"BackoffCoefficient":0,"InitialInterval":0,"MaximumAttempts":0,"MaximumInterval":0,"NonRetryableErrorTypes":null},"TotalTimeout":null},"Schema":null,"TenantId":"tenant"},"Kind":"submit","Parent":""}','test','example.test/test','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','',X'6E756C6C');
INSERT INTO "jobdb_goal_preparations" VALUES('tenant','parent',NULL,'3MsuXnFu3B0DCkDSzH2uWTKIGQf',0,'{"Data":"0c4343b582389baf9120f3b73ebb37205675e0b5a5317b61a2c365e0d1f94c5e","Job":{"AvailableAt":null,"Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Data":null,"Dependencies":null,"JobID":"","JobType":"work","Metadata":null,"Prerequisites":null,"RunPolicy":{"InvocationTimeout":null,"Retry":{"BackoffCoefficient":0,"InitialInterval":0,"MaximumAttempts":0,"MaximumInterval":0,"NonRetryableErrorTypes":null},"TotalTimeout":null},"Schema":null,"TenantId":"tenant"},"Kind":"submit","Parent":""}','test','example.test/test','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','',X'6E756C6C');
INSERT INTO "jobdb_goal_preparations" VALUES('tenant','b','restart-b','3MsuXgL5Qk6SWgHu26tWsagDSX1',0,'{"Input":"","Job":{"Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Dependencies":null,"ExecutionRestart":null,"ExtraTaskInput":null,"ExtraTaskOutput":null,"JobID":"","LastStepToKeep":0,"Prerequisites":null,"PriorJobKey":{"jobId":"a","tenantId":"tenant"},"Schema":null,"ShareGoal":false},"Kind":"restart","Output":"","Parent":"parent"}','test','','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','parent','a',X'6E756C6C');
INSERT INTO "jobdb_goal_preparations" VALUES('tenant','c','restart-c','3MsuXkBKg8D1BTeD4jiSPRjRkk4',0,'{"Input":"","Job":{"Cell":"","CellRepo":"","ClientPayloadUpdate":null,"Dependencies":null,"ExecutionRestart":null,"ExtraTaskInput":null,"ExtraTaskOutput":null,"JobID":"","LastStepToKeep":0,"Prerequisites":null,"PriorJobKey":{"jobId":"b","tenantId":"tenant"},"Schema":null,"ShareGoal":false},"Kind":"restart","Output":"","Parent":""}','test','','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','b',X'6E756C6C');
CREATE TABLE jobdb_handoff_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, request_id TEXT,
 previous_id TEXT NOT NULL, principal TEXT NOT NULL, outcome TEXT NOT NULL DEFAULT '',
 PRIMARY KEY(tenant_id, job_id), UNIQUE(tenant_id, request_id)
);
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
INSERT INTO "jobdb_jobs" VALUES('tenant','a','3MsuXmftBZpToPjZgnxMTtr8fC2','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','work','work','',X'0A0D0A0B11000000000000F03F2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',NULL,NULL,X'',1796151637420840298,NULL,1796151637420840298,1796151637420840298,NULL,NULL,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,NULL);
INSERT INTO "jobdb_jobs" VALUES('tenant','parent','3MsuXnFu3B0DCkDSzH2uWTKIGQf','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','work','work','',X'0A0D0A0B11000000000000F03F2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',NULL,NULL,X'',1796151637422439818,NULL,1796151637422439818,1796151637423140749,NULL,NULL,0,NULL,NULL,0,'3MsuXgfLbRKKmDKBQ8lVQt9hqGa','parent-worker',1796155237423140749,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,1796151637423140749);
INSERT INTO "jobdb_jobs" VALUES('tenant','b','3MsuXgL5Qk6SWgHu26tWsagDSX1','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','work','work','',X'0A0D0A0B11000000000000F03F2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',X'7B22696E7465726E616C223A7B22706172656E744A6F624964223A22706172656E74227D7D','parent',X'',1796151637424385787,NULL,1796151637424385787,1796151637424385787,NULL,NULL,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,NULL);
INSERT INTO "jobdb_jobs" VALUES('tenant','c','3MsuXkBKg8D1BTeD4jiSPRjRkk4','3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','','work','work','',X'0A0D0A0B11000000000000F03F2001',NULL,0,'5ad38304b535c2987dbd24657c1a11b884984ff600d9f389deb0d4e634fee792',NULL,NULL,X'',1796151637425840539,NULL,1796151637425840539,1796151637425840539,NULL,NULL,0,NULL,NULL,0,NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL,'EXECUTION',1,NULL,NULL,NULL,NULL,NULL,5,NULL,NULL,NULL);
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
INSERT INTO "jobdb_lease_events" VALUES(1,'tenant','parent','lease_acquired',1796151637423140749,'3MsuXmehA73DtWlKsTVxWt4QkFs','test','example.test/test','3MsuXnFu3B0DCkDSzH2uWTKIGQf','work','work','','3MsuXgfLbRKKmDKBQ8lVQt9hqGa','parent-worker',1796155237423140749,NULL,'targeted',NULL);
CREATE TABLE jobdb_resource_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, lease_id TEXT NOT NULL, worker_id TEXT NOT NULL, request_id TEXT NOT NULL,
 request BLOB NOT NULL, receipt BLOB NOT NULL,
 PRIMARY KEY(tenant_id,job_id,lease_id,request_id),
 FOREIGN KEY(tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
);
CREATE TABLE jobdb_resource_sequences (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, invocation TEXT NOT NULL, attempt INTEGER NOT NULL, reason TEXT NOT NULL,
 count INTEGER NOT NULL CHECK(count>0), policy BLOB NOT NULL, allowance INTEGER NOT NULL CHECK(allowance>0),
 PRIMARY KEY(tenant_id,job_id,invocation,attempt,reason),
 FOREIGN KEY(tenant_id,job_id) REFERENCES jobdb_jobs(tenant_id,job_id) ON DELETE CASCADE
);
CREATE TABLE jobdb_schemas (
	tenant_id TEXT NOT NULL,
	schema_hash TEXT NOT NULL,
	schema_json BLOB NOT NULL,
	state TEXT NOT NULL,
	created_at_ns INTEGER NOT NULL,
	archived_at_ns INTEGER,
	PRIMARY KEY (tenant_id, schema_hash)
);
CREATE TABLE jobdb_submission_receipts (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL,
 descriptor BLOB NOT NULL, requested_cell TEXT NOT NULL,
 goal_id TEXT NOT NULL, cell_id TEXT NOT NULL, cell_name TEXT NOT NULL, cell_repo TEXT NOT NULL,
 PRIMARY KEY(tenant_id,job_id)
);
CREATE TABLE jobdb_superseded (
 tenant_id TEXT NOT NULL, job_id TEXT NOT NULL, replacement_id TEXT NOT NULL,
 PRIMARY KEY(tenant_id, job_id)
);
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
CREATE UNIQUE INDEX jobdb_jobs_append_idx ON jobdb_jobs(tenant_id,cell_id,job_type,append_key,append_gen) WHERE append_key IS NOT NULL;
CREATE UNIQUE INDEX jobdb_lease_events_acquired_unique ON jobdb_lease_events(tenant_id,job_id,lease_id) WHERE event_type='lease_acquired';
CREATE INDEX jobdb_lease_events_time_idx ON jobdb_lease_events(tenant_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_job_id_idx ON jobdb_lease_events(tenant_id,job_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_cell_id_idx ON jobdb_lease_events(tenant_id,cell_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_goal_id_idx ON jobdb_lease_events(tenant_id,goal_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_worker_id_idx ON jobdb_lease_events(tenant_id,worker_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_lease_id_idx ON jobdb_lease_events(tenant_id,lease_id,occurred_at_ns DESC,event_id DESC);
CREATE INDEX jobdb_lease_events_event_type_idx ON jobdb_lease_events(tenant_id,event_type,occurred_at_ns DESC,event_id DESC);
CREATE TRIGGER jobdb_resource_cleanup AFTER DELETE ON jobdb_jobs BEGIN
 DELETE FROM jobdb_resource_sequences WHERE tenant_id=OLD.tenant_id AND job_id=OLD.job_id;
 DELETE FROM jobdb_resource_receipts WHERE tenant_id=OLD.tenant_id AND job_id=OLD.job_id;
END;
CREATE INDEX idx_jobdb_chapter_stories_anthology_story
ON jobdb_chapter_stories(anthology_id, story_id);
CREATE INDEX idx_jobdb_chapter_chapters_story_ordinal
ON jobdb_chapter_chapters(anthology_id, story_id, ordinal);
DELETE FROM "sqlite_sequence";
INSERT INTO "sqlite_sequence" VALUES('jobdb_lease_events',1);
COMMIT;
PRAGMA user_version=15;
