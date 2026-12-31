import pg from 'pg';
import type { Database } from './database.js';
import { catalogHistoryIndexes } from './resource-catalog.js';
import { initializeResourceReservations } from './resource-reservations.js';
import {initializeObservationInterests} from './observation-interests.js';
import { initializeReleaseEvaluation } from './release-evaluation.js';
import {initializeOntologyDataMigrations} from './ontology-migrations.js';
import {initializeEntityResolution} from './entity-resolution.js';
import {initializeSemantic} from './semantic.js';
import {initializeApplications} from './applications.js';
import {initializeWorkflowMonitors} from './workflow-monitors.js';
import {initializeAutomation} from './automation.js';
import {initializeScenarioLifecycle} from './scenarios.js';
import { initializeMachineryStates } from './machinery-state.js';
import {initializeActionUndo} from './action-journal.js';
import { initializeObjectSets } from './object-sets.js';
import { initializeChangeSubscriptions } from './change-subscriptions.js';
import { initializeLogArchives } from './log-retention.js';
import { initializeProviderBudgets } from './provider-budgets.js';
import { initializeProcessNotifications } from './process-notifications.js';
import { initializeNotificationEgress } from './notification-egress.js';
import { initializeFunctionArtifacts } from './component-functions.js';
import { initializeComponentOAuthGrants } from './component-source-oauth.js';
import { initializeFunctionInvocations } from './function-invocations.js';
import { initializeGovernance } from './governance.js';
import { initializeEffects } from './effects.js';
import { initializeIndexing } from './indexing.js';
import { initializeDataConnections } from './data-connections.js';
import { initializePipelines } from './pipelines.js';
import { initializePipelineSyncSchedules } from './pipeline-sync.js';
import { initializeCandidateBundles } from './candidate-bundles.js';
import { initializeComputeRegistry } from './compute-registry.js';
import { initializeSolutionPackages } from './solution-packages.js';
import { initializeComponentPackages } from './component-packages.js';
import { initializeAiFdeApplyOutbox } from './aifde-apply-outbox.js';
import { workflowGraphTrialDdl } from './workflow-graph-trial-storage.js';
import { initializeWorkflowTrials } from './workflow-trials.js';
import { initializeSchemaMigrations } from './online-migration.js';
import { initializeInboundListeners } from './inbound-listeners.js';
import { initializeTimeSeries } from './time-series-sync.js';
import { initializeEditHistory } from './edit-history.js';
import { initializeMaterializations } from './materializations.js';
import { initializeDataHealth } from './data-health.js';
import { initializeFullTextSearch } from './full-text-search.js';
import { initializeMediaSets } from './media-sets.js';
import { initializeDatasets } from './datasets.js';
import { initializeObjectUniqueKeys } from './unique-keys.js';
import { initializeQueryUsage } from './query-usage.js';
import { initializeSecurity } from './security.js';
import { initializeScenarioEvaluations } from './scenario-evaluation.js';
import { initializeMachineryHistory } from './machinery-history.js';
import { initializeExecutionTrace } from './execution-trace.js';
import { initializeAccounts } from './accounts.js';
import { initializeWorkbenchSessions } from './workbench-sessions.js';
import { initializeOrganizations } from './organizations.js';

async function installChangeCommitNotifyTrigger(db: Database) {
  const s = db.schema;
  const rel = pg.escapeLiteral(`${s}.change_commits`);
  const createTrigger = pg.escapeLiteral(
    `CREATE TRIGGER eigos_notify_change_commit AFTER INSERT ON ${s}.change_commits FOR EACH ROW EXECUTE FUNCTION ${s}.notify_change_commit()`,
  );
  await db.query(`
      CREATE OR REPLACE FUNCTION ${s}.notify_change_commit() RETURNS trigger
      LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $cc_fn$
      BEGIN
        PERFORM pg_catalog.pg_notify(
          'eigos_change_commits',
          pg_catalog.json_build_object('schema', TG_TABLE_SCHEMA, 'owner', NEW.owner, 'commit', NEW.commit_seq)::text
        );
        RETURN NEW;
      END $cc_fn$;
      DO $cc_trg$
      DECLARE
        rel_oid regclass := pg_catalog.to_regclass(${rel});
      BEGIN
        IF rel_oid IS NOT NULL AND NOT EXISTS (
          SELECT 1 FROM pg_catalog.pg_trigger
          WHERE tgrelid = rel_oid AND tgname = 'eigos_notify_change_commit' AND NOT tgisinternal
        ) THEN
          EXECUTE ${createTrigger};
        END IF;
      END $cc_trg$;
    `);
}

export async function initializeDatabase(db: Database) {
  const s = db.schema;
  await db.query(`CREATE SCHEMA IF NOT EXISTS ${s};
      CREATE TABLE IF NOT EXISTS ${s}.storage_identity(singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),id uuid NOT NULL DEFAULT gen_random_uuid());
      INSERT INTO ${s}.storage_identity(singleton) VALUES(true) ON CONFLICT DO NOTHING;
      CREATE TABLE IF NOT EXISTS ${s}.releases (digest text PRIMARY KEY, body jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now());
      CREATE TABLE IF NOT EXISTS ${s}.ontology (id text PRIMARY KEY, release text NOT NULL REFERENCES ${s}.releases(digest));
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS definition_digest text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS transform_id uuid;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS projection text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS runtime_id text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS bindings jsonb;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS state text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS prepared_from text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS source_fingerprint text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS projection_fingerprint text;
      ALTER TABLE ${s}.releases ADD COLUMN IF NOT EXISTS affected_types jsonb;
      CREATE TABLE IF NOT EXISTS ${s}.resource_grants (subject text NOT NULL, resource text NOT NULL, permission text NOT NULL, PRIMARY KEY(subject,resource,permission));
      CREATE TABLE IF NOT EXISTS ${s}.property_security (ontology text NOT NULL, type text NOT NULL, property text NOT NULL, PRIMARY KEY(ontology,type,property));
      CREATE TABLE IF NOT EXISTS ${s}.objects (projection text NOT NULL, owner text NOT NULL, type text NOT NULL, id text NOT NULL, revision bigint NOT NULL DEFAULT 1, properties jsonb NOT NULL, PRIMARY KEY(projection,owner,type,id));
      CREATE INDEX IF NOT EXISTS objects_properties ON ${s}.objects USING gin(properties jsonb_path_ops);
      CREATE TABLE IF NOT EXISTS ${s}.links (projection text NOT NULL, owner text NOT NULL, type text NOT NULL, from_type text NOT NULL, from_id text NOT NULL, to_type text NOT NULL, to_id text NOT NULL,
        single_from boolean NOT NULL, single_to boolean NOT NULL, properties jsonb, from_scope text, to_scope text,
        from_owner text GENERATED ALWAYS AS (COALESCE(from_scope, owner)) STORED,
        to_owner text GENERATED ALWAYS AS (COALESCE(to_scope, owner)) STORED,
        PRIMARY KEY(projection,owner,type,from_type,from_id,to_type,to_id),
        CONSTRAINT links_from_object_fkey FOREIGN KEY(projection,from_owner,from_type,from_id) REFERENCES ${s}.objects(projection,owner,type,id) ON DELETE CASCADE,
        CONSTRAINT links_to_object_fkey FOREIGN KEY(projection,to_owner,to_type,to_id) REFERENCES ${s}.objects(projection,owner,type,id) ON DELETE CASCADE);
      ALTER TABLE ${s}.links
        DROP CONSTRAINT IF EXISTS links_projection_owner_from_type_from_id_fkey,
        DROP CONSTRAINT IF EXISTS links_projection_owner_to_type_to_id_fkey,
        ADD COLUMN IF NOT EXISTS properties jsonb,
        ADD COLUMN IF NOT EXISTS from_scope text,
        ADD COLUMN IF NOT EXISTS to_scope text,
        ADD COLUMN IF NOT EXISTS from_owner text GENERATED ALWAYS AS (COALESCE(from_scope, owner)) STORED,
        ADD COLUMN IF NOT EXISTS to_owner text GENERATED ALWAYS AS (COALESCE(to_scope, owner)) STORED;
      DO $links_fk$
      BEGIN
        IF NOT EXISTS (
          SELECT 1 FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid JOIN pg_namespace n ON n.oid = r.relnamespace
          WHERE n.nspname = ${pg.escapeLiteral(s.slice(1, -1))} AND r.relname = 'links' AND c.conname = 'links_from_object_fkey'
        ) THEN
          ALTER TABLE ${s}.links ADD CONSTRAINT links_from_object_fkey
            FOREIGN KEY(projection,from_owner,from_type,from_id) REFERENCES ${s}.objects(projection,owner,type,id) ON DELETE CASCADE;
        END IF;
        IF NOT EXISTS (
          SELECT 1 FROM pg_constraint c JOIN pg_class r ON r.oid = c.conrelid JOIN pg_namespace n ON n.oid = r.relnamespace
          WHERE n.nspname = ${pg.escapeLiteral(s.slice(1, -1))} AND r.relname = 'links' AND c.conname = 'links_to_object_fkey'
        ) THEN
          ALTER TABLE ${s}.links ADD CONSTRAINT links_to_object_fkey
            FOREIGN KEY(projection,to_owner,to_type,to_id) REFERENCES ${s}.objects(projection,owner,type,id) ON DELETE CASCADE;
        END IF;
      END $links_fk$;
      CREATE INDEX IF NOT EXISTS links_reverse ON ${s}.links(projection,owner,to_type,to_id,type);
      CREATE INDEX IF NOT EXISTS links_forward ON ${s}.links(projection,owner,from_type,from_id,type);
      CREATE INDEX IF NOT EXISTS links_type_from ON ${s}.links(projection,type,from_type,from_id,owner);
      CREATE INDEX IF NOT EXISTS links_type_to ON ${s}.links(projection,type,to_type,to_id,owner);
      CREATE INDEX IF NOT EXISTS links_from_owner_fk ON ${s}.links(projection,from_owner,from_type,from_id);
      CREATE INDEX IF NOT EXISTS links_to_owner_fk ON ${s}.links(projection,to_owner,to_type,to_id);
      CREATE UNIQUE INDEX IF NOT EXISTS links_single_from ON ${s}.links(projection,owner,type,from_type,from_id) WHERE single_from;
      CREATE UNIQUE INDEX IF NOT EXISTS links_single_to ON ${s}.links(projection,owner,type,to_type,to_id) WHERE single_to;
      CREATE UNIQUE INDEX IF NOT EXISTS links_single_from_shared ON ${s}.links(projection,type,from_owner,from_type,from_id)
        WHERE single_from AND (from_owner = 'shared:public' OR from_owner LIKE 'org:%');
      CREATE UNIQUE INDEX IF NOT EXISTS links_single_to_shared ON ${s}.links(projection,type,to_owner,to_type,to_id)
        WHERE single_to AND (to_owner = 'shared:public' OR to_owner LIKE 'org:%');
      CREATE TABLE IF NOT EXISTS ${s}.actions (owner text NOT NULL, request_id text NOT NULL, digest text NOT NULL, action text NOT NULL, release text NOT NULL REFERENCES ${s}.releases(digest), result jsonb NOT NULL, applied_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(owner,request_id));
      CREATE INDEX IF NOT EXISTS actions_log_order ON ${s}.actions(owner,release,applied_at DESC,request_id DESC);
      ALTER TABLE ${s}.actions ADD COLUMN IF NOT EXISTS executor_kind text;
      ALTER TABLE ${s}.actions ADD COLUMN IF NOT EXISTS executor_id text;
      ALTER TABLE ${s}.actions ADD COLUMN IF NOT EXISTS task_id uuid;
      CREATE TABLE IF NOT EXISTS ${s}.tasks (id uuid PRIMARY KEY, owner text NOT NULL, request_id text NOT NULL, input_digest text NOT NULL, input jsonb NOT NULL, release text NOT NULL REFERENCES ${s}.releases(digest), scopes jsonb NOT NULL,
        state text NOT NULL DEFAULT 'submitted', token uuid, lease_until timestamptz, result jsonb, error text, created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(owner,request_id));
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS result_permissions jsonb;
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS available_at timestamptz NOT NULL DEFAULT now();
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS execution_step integer NOT NULL DEFAULT 0;
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS conversation_id text;
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS conversation_batch bigint;
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS message_count integer NOT NULL DEFAULT 1;
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS task_kind text NOT NULL DEFAULT 'user';
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS first_claimed_at timestamptz;
      ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS cooperative_refunds integer NOT NULL DEFAULT 0;
      CREATE INDEX IF NOT EXISTS tasks_queue ON ${s}.tasks(state,created_at);
      CREATE INDEX IF NOT EXISTS tasks_submitted_available ON ${s}.tasks(available_at,created_at) WHERE state='submitted';
      CREATE INDEX IF NOT EXISTS tasks_working_lease ON ${s}.tasks(lease_until) WHERE state='working';
      CREATE UNIQUE INDEX IF NOT EXISTS tasks_conversation_batch ON ${s}.tasks(owner,conversation_id,conversation_batch) WHERE conversation_id IS NOT NULL;
      CREATE INDEX IF NOT EXISTS tasks_conversation_pending ON ${s}.tasks(owner,conversation_id,conversation_batch)
        WHERE conversation_id IS NOT NULL AND state IN('submitted','working','input-required');
      CREATE INDEX IF NOT EXISTS tasks_conversation_available ON ${s}.tasks(available_at) WHERE conversation_id IS NOT NULL AND state='submitted';
      -- Runtime budgets (06.1, 06.2): the running tasks of an owner, and when each owner was last served.
      CREATE INDEX IF NOT EXISTS tasks_owner_working ON ${s}.tasks(owner) WHERE state='working';
      CREATE TABLE IF NOT EXISTS ${s}.task_turns (owner text PRIMARY KEY, served_at timestamptz NOT NULL);
      CREATE TABLE IF NOT EXISTS ${s}.task_inbox_events (
        owner text NOT NULL, request_id text NOT NULL, input_digest text NOT NULL, message text NOT NULL,
        task_id uuid NOT NULL REFERENCES ${s}.tasks(id), position integer NOT NULL,
        received_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(owner,request_id), UNIQUE(task_id,position));
      CREATE TABLE IF NOT EXISTS ${s}.source_calls (task_id uuid NOT NULL REFERENCES ${s}.tasks(id), name text NOT NULL, state text NOT NULL, input_digest text NOT NULL, result jsonb, PRIMARY KEY(task_id,name));
      ALTER TABLE ${s}.source_calls ADD COLUMN IF NOT EXISTS lease_token uuid;`);
  // Existing tasks already pin a release. Derive ownership from that release for every producer,
  // including cognitive and scheduled tasks, and backfill old inbox rows in the same transaction.
  await db.query(`DO $migration$ BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='${s}.tasks'::regclass AND attname='ontology' AND NOT attisdropped) THEN
        ALTER TABLE ${s}.tasks ADD COLUMN ontology text;
        UPDATE ${s}.tasks t SET ontology=r.body->>'id' FROM ${s}.releases r WHERE r.digest=t.release;
        ALTER TABLE ${s}.tasks ALTER COLUMN ontology SET NOT NULL;
        CREATE FUNCTION ${s}.assign_task_ontology() RETURNS trigger LANGUAGE plpgsql AS $fn$ BEGIN
          SELECT body->>'id' INTO STRICT NEW.ontology FROM ${s}.releases WHERE digest=NEW.release;
          RETURN NEW;
        END $fn$;
        CREATE TRIGGER assign_task_ontology BEFORE INSERT OR UPDATE OF release,ontology ON ${s}.tasks
          FOR EACH ROW EXECUTE FUNCTION ${s}.assign_task_ontology();
        ALTER TABLE ${s}.task_inbox_events ADD COLUMN ontology text;
        UPDATE ${s}.task_inbox_events e SET ontology=t.ontology FROM ${s}.tasks t WHERE t.id=e.task_id;
        ALTER TABLE ${s}.task_inbox_events ALTER COLUMN ontology SET NOT NULL;
        ALTER TABLE ${s}.task_inbox_events DROP CONSTRAINT task_inbox_events_pkey, ADD PRIMARY KEY(ontology,owner,request_id);
        ALTER TABLE ${s}.tasks DROP CONSTRAINT IF EXISTS tasks_owner_request_id_key, ADD UNIQUE(ontology,owner,request_id);
        DROP INDEX ${s}.tasks_conversation_batch;
        CREATE UNIQUE INDEX tasks_conversation_batch ON ${s}.tasks(ontology,owner,conversation_id,conversation_batch) WHERE conversation_id IS NOT NULL;
      END IF;
    END $migration$`);
  await initializeAccounts(db);
  await initializeWorkbenchSessions(db);
  await db.query(`
      CREATE TABLE IF NOT EXISTS ${s}.scenarios (id uuid PRIMARY KEY, owner text NOT NULL, request_id text NOT NULL, name text NOT NULL,
        release text NOT NULL REFERENCES ${s}.releases(digest), revision bigint NOT NULL DEFAULT 1, state text NOT NULL DEFAULT 'open',
        created_at timestamptz NOT NULL DEFAULT now(), expires_at timestamptz NOT NULL DEFAULT now()+interval '31 days', UNIQUE(owner,request_id));
      CREATE TABLE IF NOT EXISTS ${s}.scenario_objects (scenario_id uuid NOT NULL REFERENCES ${s}.scenarios(id), owner text NOT NULL,
        type text NOT NULL, id text NOT NULL, base_revision bigint, base_properties jsonb, base_links jsonb NOT NULL, revision bigint NOT NULL, properties jsonb,
        PRIMARY KEY(scenario_id,owner,type,id));
      CREATE TABLE IF NOT EXISTS ${s}.scenario_links (scenario_id uuid NOT NULL REFERENCES ${s}.scenarios(id), owner text NOT NULL,
        type text NOT NULL, from_type text NOT NULL, from_id text NOT NULL, to_type text NOT NULL, to_id text NOT NULL,
        single_from boolean NOT NULL, single_to boolean NOT NULL, base_present boolean NOT NULL, removed boolean NOT NULL,
        properties jsonb, base_properties jsonb, from_scope text, to_scope text,
        PRIMARY KEY(scenario_id,owner,type,from_type,from_id,to_type,to_id));
      ALTER TABLE ${s}.scenario_links ADD COLUMN IF NOT EXISTS properties jsonb, ADD COLUMN IF NOT EXISTS base_properties jsonb,
        ADD COLUMN IF NOT EXISTS from_scope text, ADD COLUMN IF NOT EXISTS to_scope text;
      ALTER TABLE ${s}.scenarios ADD COLUMN IF NOT EXISTS created_by text;
      CREATE TABLE IF NOT EXISTS ${s}.scenario_actions (scenario_id uuid NOT NULL REFERENCES ${s}.scenarios(id), owner text NOT NULL,
        request_id text NOT NULL, digest text NOT NULL, action text NOT NULL, result jsonb NOT NULL, requirements jsonb NOT NULL,
        PRIMARY KEY(scenario_id,owner,request_id));
      CREATE TABLE IF NOT EXISTS ${s}.pa_requests (id uuid PRIMARY KEY, task_id uuid NOT NULL REFERENCES ${s}.tasks(id), owner text NOT NULL,
        request_key text NOT NULL, request jsonb NOT NULL, response jsonb, response_digest text, created_at timestamptz NOT NULL DEFAULT now(),
        UNIQUE(task_id,request_key));
      CREATE TABLE IF NOT EXISTS ${s}.external_operations (owner text NOT NULL,operation_key text NOT NULL,scope_digest text NOT NULL,state text NOT NULL,result jsonb,
        requirements jsonb NOT NULL DEFAULT '[]',created_at timestamptz NOT NULL DEFAULT now(),updated_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(owner,operation_key));
      CREATE TABLE IF NOT EXISTS ${s}.scheduled_actions (id text NOT NULL,owner text NOT NULL,body jsonb NOT NULL,scopes jsonb NOT NULL,run_at timestamptz NOT NULL,deadline timestamptz NOT NULL,
        state text NOT NULL DEFAULT 'scheduled',task_id uuid UNIQUE REFERENCES ${s}.tasks(id),error text,created_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(owner,id));
      ALTER TABLE ${s}.scheduled_actions ADD COLUMN IF NOT EXISTS machinery_retry_at timestamptz;
      CREATE INDEX IF NOT EXISTS scheduled_actions_inputs ON ${s}.scheduled_actions USING gin(body jsonb_path_ops) WHERE state='scheduled';
      CREATE INDEX IF NOT EXISTS scheduled_actions_due ON ${s}.scheduled_actions(run_at) WHERE state='scheduled';`);
  await db.query(`ALTER TABLE ${s}.tasks ADD COLUMN IF NOT EXISTS workflow_trace jsonb NOT NULL DEFAULT '[]'`);
  await db.query(`ALTER TABLE ${s}.scheduled_actions ADD COLUMN IF NOT EXISTS continue_at timestamptz`);
  await db.query(`ALTER TABLE ${s}.external_operations ADD COLUMN IF NOT EXISTS requirements jsonb NOT NULL DEFAULT '[]'`);

  await initializeOntologyDataMigrations(db);
  await initializeEntityResolution(db);
  await initializeSemantic(db);
  await initializeApplications(db);
  await initializeAutomation(db);
  await initializeWorkflowMonitors(db);
  await initializeObservationInterests(db);
  await initializeMachineryHistory(db);
  await initializeScenarioEvaluations(db);
  await initializeReleaseEvaluation(db);
  await initializeScenarioLifecycle(db);
  await initializeMachineryStates(db);
  await initializeActionUndo(db);
  await initializeSecurity(db);
  await initializeOrganizations(db);
  await initializeObjectSets(db);
  await initializeGovernance(db);
  await initializeEffects(db);
  await initializeEditHistory(db);
  await installChangeCommitNotifyTrigger(db);
  await initializeChangeSubscriptions(db);
  await initializeLogArchives(db);
  await initializeProviderBudgets(db);
  await initializeResourceReservations(db);
  await initializeProcessNotifications(db);
  await initializeNotificationEgress(db);
  await initializeFunctionArtifacts(db);
  await initializeComponentOAuthGrants(db);
  await initializeFunctionInvocations(db);
  await initializeExecutionTrace(db);
  await initializeQueryUsage(db);
  await initializeIndexing(db);
  await initializeDataConnections(db);
  await initializePipelines(db);
  await initializePipelineSyncSchedules(db);
  await initializeCandidateBundles(db);
  await initializeComputeRegistry(db);
  await db.query(
    `CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_endpoint_idx
         ON ${s}.ml_prediction_outcomes (owner, ontology, endpoint_id, observed_at DESC)`,
  );
  await initializeSolutionPackages(db);
  await db.query(catalogHistoryIndexes.map(index =>
    `CREATE INDEX IF NOT EXISTS ${index.name} ON ${s}.${index.table} ${index.definition}`).join(';'));
  await initializeComponentPackages(db);
  await initializeAiFdeApplyOutbox(db);
  await initializeWorkflowTrials(db);
  await db.query(workflowGraphTrialDdl(db.schema));
  await initializeSchemaMigrations(db);
  await initializeInboundListeners(db);
  await initializeTimeSeries(db);
  await initializeMaterializations(db);
  await initializeDataHealth(db);
  await initializeFullTextSearch(db);
  await initializeMediaSets(db);
  await initializeDatasets(db);
  await initializeObjectUniqueKeys(db);
}
