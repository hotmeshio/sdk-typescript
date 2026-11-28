import { PruneOptions, PruneResult } from '../../types/dba';
import {
  DeleteRetentionBatchOptions,
  ReadRetentionOverviewOptions,
  ReadRetentionPressureOptions,
  RetentionApp,
  RetentionBatchResult,
  RetentionOverview,
  RetentionPressure,
  RetentionSurvey,
  SurveyRetentionOptions,
} from '../../types/retention';
import { guid } from '../../modules/utils';
import { PostgresConnection } from '../connector/providers/postgres';
import {
  PostgresClassType,
  PostgresClientOptions,
  PostgresClientType,
} from '../../types/postgres';

import * as retention from './retention';

/**
 * Database maintenance operations for HotMesh's Postgres backend.
 *
 * HotMesh uses soft-delete patterns: expired jobs and stream messages
 * retain their rows with `expired_at` set but are never physically
 * removed during normal operation. Over time, three tables accumulate
 * dead rows:
 *
 * | Table | What accumulates |
 * |---|---|
 * | `{appId}.jobs` | Completed/expired jobs with `expired_at` set |
 * | `{appId}.jobs_attributes` | Execution artifacts (`adata`, `hmark`, `status`, `other`) that are only needed during workflow execution |
 * | `{appId}.engine_streams` | Processed engine stream messages with `expired_at` set |
 * | `{appId}.worker_streams` | Processed worker stream messages with `expired_at` set |
 * | `{appId}.signal_registry` | Consumed hook signals and stale pending signals with `expiry` set |
 *
 * The `DBA` service addresses this with two methods:
 *
 * - {@link DBA.prune | prune()} — Targets any combination of jobs,
 *   streams, and attributes independently. Each table can be pruned on
 *   its own schedule with its own retention window.
 * - {@link DBA.deploy | deploy()} — Pre-deploys the Postgres function
 *   (e.g., during CI/CD migrations) without running a prune.
 *
 * ## Guided retention
 *
 * For large tables, four methods let a caller survey first and then
 * delete in small, paced batches it controls. They run plain
 * parameterized SQL on a client the caller owns: no DDL, no deployed
 * functions, no schema changes.
 *
 * - {@link DBA.discoverRetentionApps | discoverRetentionApps()} — app
 *   schemas that hold jobs and stream tables
 * - {@link DBA.surveyRetention | surveyRetention()} — what a walk would
 *   delete and keep, with storage and health, in one snapshot
 * - {@link DBA.deleteRetentionBatch | deleteRetentionBatch()} — one
 *   bounded, oldest-first batch; `rehearse` rolls it back
 * - {@link DBA.readRetentionPressure | readRetentionPressure()} —
 *   backlog, replication lag, blocked sessions and dead rows
 * - {@link DBA.readRetentionOverview | readRetentionOverview()} — sizes
 *   and the oldest settled row per target, from indexes and statistics
 *
 * A job is eligible only when it finished, its engine retention
 * (`expired_at`) ended before the frozen `asOf`, it completed
 * (`updated_at`) before `before`, no pending escalation names its
 * workflow, and its root or parent workflow is not running. A stream
 * message is eligible when it was processed before `before` and is not
 * dead-lettered unless asked.
 *
 * ## Attribute stripping preserves export history
 *
 * Stripping removes `adata`, `hmark`, `status`, and `other` attributes
 * from completed jobs while preserving:
 * - `jdata` — workflow return data
 * - `udata` — user-searchable data
 * - `jmark` — timeline markers needed for workflow execution export
 *
 * Set `keepHmark: true` to also preserve `hmark` (activity state markers).
 *
 * ## Entity-scoped pruning
 *
 * Use `entities` to restrict pruning/stripping to specific entity types
 * (e.g., `['book', 'author']`). Use `pruneTransient` to delete expired
 * jobs with no entity (`entity IS NULL`).
 *
 * ## Idempotent stripping with `pruned_at`
 *
 * After stripping, jobs are marked with `pruned_at = NOW()`. Subsequent
 * prune calls skip already-pruned jobs, making the operation idempotent
 * and efficient for repeated scheduling.
 *
 * ## Independent cron schedules (TypeScript)
 *
 * @example
 * ```typescript
 * import { Client as Postgres } from 'pg';
 * import { DBA } from '@hotmeshio/hotmesh';
 *
 * const connection = {
 *   class: Postgres,
 *   options: { connectionString: 'postgresql://usr:pwd@localhost:5432/db' },
 * };
 *
 * // Cron 1 — Nightly: strip execution artifacts from completed jobs
 * await DBA.prune({
 *   appId: 'myapp', connection,
 *   jobs: false, streams: false, attributes: true,
 * });
 *
 * // Cron 2 — Hourly: aggressive engine stream cleanup, conservative worker streams
 * await DBA.prune({
 *   appId: 'myapp', connection,
 *   jobs: false, attributes: false,
 *   engineStreams: true,
 *   engineStreamsExpire: '24 hours',
 *   workerStreams: true,
 *   workerStreamsExpire: '90 days',  // preserve for export fidelity
 * });
 *
 * // Cron 3 — Weekly: remove expired 'book' jobs older than 30 days
 * await DBA.prune({
 *   appId: 'myapp', connection,
 *   expire: '30 days',
 *   jobs: true, streams: false,
 *   entities: ['book'],
 * });
 *
 * // Cron 4 — Weekly: remove transient (no entity) expired jobs
 * await DBA.prune({
 *   appId: 'myapp', connection,
 *   expire: '7 days',
 *   jobs: false, streams: false,
 *   pruneTransient: true,
 * });
 * ```
 *
 * ## Direct SQL (schedulable via pg_cron)
 *
 * The underlying Postgres function can be called directly, without
 * the TypeScript SDK. The first 4 parameters are backwards-compatible:
 *
 * ```sql
 * -- Strip attributes only (keep all jobs and streams)
 * SELECT * FROM myapp.prune('0 seconds', false, false, true);
 *
 * -- Prune only 'book' entity jobs older than 30 days
 * SELECT * FROM myapp.prune('30 days', true, false, false, ARRAY['book']);
 *
 * -- Prune everything older than 7 days and strip attributes
 * SELECT * FROM myapp.prune('7 days', true, true, true);
 *
 * -- Independent stream retention: engine 24h, worker 90 days
 * SELECT * FROM myapp.prune(
 *   '7 days', true, false, false, NULL, false, false,
 *   true, true,                          -- prune_engine_streams, prune_worker_streams
 *   INTERVAL '24 hours', INTERVAL '90 days'  -- per-table retention
 * );
 * ```
 */
class DBA {
  /**
   * @private
   */
  constructor() {}

  /**
   * Derives a deterministic advisory lock ID from an appId.
   * Uses a different offset than the stream/store lock IDs to
   * avoid collisions with those deployment locks.
   * @private
   */
  static getAdvisoryLockId(appId: string): number {
    let hash = 0x44424130; // 'DBA0' — distinct namespace
    for (let i = 0; i < appId.length; i++) {
      hash = (hash << 5) - hash + appId.charCodeAt(i);
      hash |= 0;
    }
    return Math.abs(hash);
  }

  /**
   * Sanitizes an appId for use as a Postgres schema name.
   * Mirrors the naming logic used during table deployment.
   * @private
   */
  static safeName(input: string): string {
    if (!input) return 'connections';
    let name = input.trim().toLowerCase();
    name = name.replace(/[^a-z0-9]+/g, '_');
    if (name.length > 63) {
      name = name.slice(0, 63);
    }
    name = name.replace(/_+$/g, '');
    return name || 'connections';
  }

  /**
   * Acquires a Postgres client from the connection config.
   * @private
   */
  static async getClient(
    connection: PruneOptions['connection'],
  ): Promise<{
    client: PostgresClientType;
    release: () => Promise<void>;
  }> {
    if (PostgresConnection.isPoolClient(connection.class)) {
      const poolClient = await (connection.class as any).connect();
      return {
        client: poolClient as PostgresClientType,
        release: async () => poolClient.release(),
      };
    }
    const pgConnection = await PostgresConnection.connect(
      guid(),
      connection.class as PostgresClassType,
      connection.options as PostgresClientOptions,
    );
    return {
      client: pgConnection.getClient(),
      release: async () => {},
    };
  }

  /**
   * Returns migration SQL for the `pruned_at` column.
   * Handles existing deployments that lack the column.
   * @private
   */
  static getMigrationSQL(schema: string): string {
    return `
      ALTER TABLE ${schema}.jobs
      ADD COLUMN IF NOT EXISTS pruned_at TIMESTAMP WITH TIME ZONE;

      CREATE INDEX IF NOT EXISTS idx_jobs_pruned_at
      ON ${schema}.jobs (pruned_at) WHERE pruned_at IS NULL;
    `;
  }

  /**
   * Returns the SQL for the server-side `prune()` function.
   * @private
   */
  static getPruneFunctionSQL(schema: string): string {
    return `
      CREATE OR REPLACE FUNCTION ${schema}.prune(
        retention INTERVAL DEFAULT INTERVAL '7 days',
        prune_jobs BOOLEAN DEFAULT TRUE,
        prune_streams BOOLEAN DEFAULT TRUE,
        strip_attributes BOOLEAN DEFAULT FALSE,
        entity_list TEXT[] DEFAULT NULL,
        prune_transient BOOLEAN DEFAULT FALSE,
        keep_hmark BOOLEAN DEFAULT FALSE,
        prune_engine_streams BOOLEAN DEFAULT NULL,
        prune_worker_streams BOOLEAN DEFAULT NULL,
        engine_streams_retention INTERVAL DEFAULT NULL,
        worker_streams_retention INTERVAL DEFAULT NULL,
        prune_signals BOOLEAN DEFAULT TRUE
      )
      RETURNS TABLE(
        deleted_jobs BIGINT,
        deleted_streams BIGINT,
        deleted_engine_streams BIGINT,
        deleted_worker_streams BIGINT,
        stripped_attributes BIGINT,
        deleted_transient BIGINT,
        marked_pruned BIGINT,
        deleted_signals BIGINT
      )
      LANGUAGE plpgsql
      AS $$
      DECLARE
        v_deleted_jobs BIGINT := 0;
        v_deleted_engine_streams BIGINT := 0;
        v_deleted_worker_streams BIGINT := 0;
        v_stripped_attributes BIGINT := 0;
        v_deleted_transient BIGINT := 0;
        v_marked_pruned BIGINT := 0;
        v_deleted_signals BIGINT := 0;
        v_do_engine BOOLEAN;
        v_do_worker BOOLEAN;
        v_engine_retention INTERVAL;
        v_worker_retention INTERVAL;
      BEGIN
        -- Resolve per-table overrides (fall back to legacy prune_streams + retention)
        v_do_engine := COALESCE(prune_engine_streams, prune_streams);
        v_do_worker := COALESCE(prune_worker_streams, prune_streams);
        v_engine_retention := COALESCE(engine_streams_retention, retention);
        v_worker_retention := COALESCE(worker_streams_retention, retention);

        -- 1. Hard-delete expired jobs older than the retention window.
        --    FK CASCADE on jobs_attributes handles attribute cleanup.
        --    Optionally scoped to an entity allowlist.
        IF prune_jobs THEN
          DELETE FROM ${schema}.jobs
          WHERE expired_at IS NOT NULL
            AND expired_at < NOW() - retention
            AND (entity_list IS NULL OR entity = ANY(entity_list));
          GET DIAGNOSTICS v_deleted_jobs = ROW_COUNT;
        END IF;

        -- 2. Hard-delete transient (entity IS NULL) expired jobs.
        IF prune_transient THEN
          DELETE FROM ${schema}.jobs
          WHERE entity IS NULL
            AND expired_at IS NOT NULL
            AND expired_at < NOW() - retention;
          GET DIAGNOSTICS v_deleted_transient = ROW_COUNT;
        END IF;

        -- 3. Hard-delete expired engine stream messages.
        IF v_do_engine THEN
          DELETE FROM ${schema}.engine_streams
          WHERE expired_at IS NOT NULL
            AND expired_at < NOW() - v_engine_retention;
          GET DIAGNOSTICS v_deleted_engine_streams = ROW_COUNT;
        END IF;

        -- 4. Hard-delete expired worker stream messages.
        IF v_do_worker THEN
          DELETE FROM ${schema}.worker_streams
          WHERE expired_at IS NOT NULL
            AND expired_at < NOW() - v_worker_retention;
          GET DIAGNOSTICS v_deleted_worker_streams = ROW_COUNT;
        END IF;

        -- 5. Strip execution artifacts from completed, live, un-pruned jobs.
        --    Always preserves: jdata, udata, jmark (timeline/export history).
        --    Optionally preserves: hmark (when keep_hmark is true).
        IF strip_attributes THEN
          WITH target_jobs AS (
            SELECT id FROM ${schema}.jobs
            WHERE status = 0
              AND is_live = TRUE
              AND pruned_at IS NULL
              AND (entity_list IS NULL OR entity = ANY(entity_list))
          ),
          deleted AS (
            DELETE FROM ${schema}.jobs_attributes
            WHERE job_id IN (SELECT id FROM target_jobs)
              AND type NOT IN ('jdata', 'udata', 'jmark')
              AND (keep_hmark = FALSE OR type <> 'hmark')
            RETURNING job_id
          )
          SELECT COUNT(*) INTO v_stripped_attributes FROM deleted;

          -- Mark pruned jobs so they are skipped on future runs.
          WITH target_jobs AS (
            SELECT id FROM ${schema}.jobs
            WHERE status = 0
              AND is_live = TRUE
              AND pruned_at IS NULL
              AND (entity_list IS NULL OR entity = ANY(entity_list))
          )
          UPDATE ${schema}.jobs
          SET pruned_at = NOW()
          WHERE id IN (SELECT id FROM target_jobs);
          GET DIAGNOSTICS v_marked_pruned = ROW_COUNT;
        END IF;

        -- 6. Hard-delete expired signal_registry rows.
        --    Includes consumed hook signals and stale pending signals.
        IF prune_signals THEN
          DELETE FROM ${schema}.signal_registry
          WHERE expiry IS NOT NULL
            AND expiry <= NOW();
          GET DIAGNOSTICS v_deleted_signals = ROW_COUNT;
        END IF;

        deleted_jobs := v_deleted_jobs;
        deleted_streams := v_deleted_engine_streams + v_deleted_worker_streams;
        deleted_engine_streams := v_deleted_engine_streams;
        deleted_worker_streams := v_deleted_worker_streams;
        stripped_attributes := v_stripped_attributes;
        deleted_transient := v_deleted_transient;
        marked_pruned := v_marked_pruned;
        deleted_signals := v_deleted_signals;
        RETURN NEXT;
      END;
      $$;
    `;
  }

  /**
   * Deploys the `prune()` Postgres function into the target schema.
   * Also runs schema migrations (e.g., adding `pruned_at` column).
   * Idempotent — uses `CREATE OR REPLACE` and `IF NOT EXISTS`.
   *
   * The function is automatically deployed when {@link DBA.prune} is called,
   * but this method is exposed for explicit control (e.g., CI/CD
   * migration scripts that provision database objects before the
   * application starts).
   *
   * @param connection - Postgres provider configuration
   * @param appId - Application identifier (schema name)
   *
   * @example
   * ```typescript
   * import { Client as Postgres } from 'pg';
   * import { DBA } from '@hotmeshio/hotmesh';
   *
   * // Pre-deploy during CI/CD migration
   * await DBA.deploy(
   *   {
   *     class: Postgres,
   *     options: { connectionString: 'postgresql://usr:pwd@localhost:5432/db' }
   *   },
   *   'myapp',
   * );
   * ```
   *
   * @deprecated Use the guided retention methods: {@link DBA.surveyRetention}
   * to plan and {@link DBA.deleteRetentionBatch} to delete in bounded,
   * oldest-first batches. They run plain SQL with no deployed function or DDL.
   */
  static async deploy(
    connection: PruneOptions['connection'],
    appId: string,
  ): Promise<void> {
    const schema = DBA.safeName(appId);
    const { client, release } = await DBA.getClient(connection);
    try {
      // Guard DDL with an advisory lock. CREATE INDEX IF NOT EXISTS
      // is not atomic under concurrent transactions — two sessions
      // can both see the index as absent, causing a unique_violation
      // on pg_class_relname_nsp_index.
      const lockId = DBA.getAdvisoryLockId(appId);
      const lockResult = await client.query(
        'SELECT pg_try_advisory_lock($1) AS locked',
        [lockId],
      );
      if (lockResult.rows[0].locked) {
        try {
          await client.query(DBA.getMigrationSQL(schema));
          await client.query(DBA.getPruneFunctionSQL(schema));
        } finally {
          await client.query('SELECT pg_advisory_unlock($1)', [lockId]);
        }
      }
      // If another session holds the lock it is already running
      // the same idempotent DDL — safe to skip.
    } finally {
      await release();
    }
  }

  /**
   * Prunes expired data and/or strips execution artifacts from
   * completed jobs. Each operation is independently controlled,
   * so callers can target a single table per cron schedule.
   *
   * Operations (each enabled individually):
   * 1. **jobs** — Hard-deletes expired jobs older than the retention
   *    window (FK CASCADE removes their attributes automatically).
   *    Scoped by `entities` when set.
   * 2. **streams** — Hard-deletes expired stream messages older than
   *    the retention window
   * 3. **attributes** — Strips non-essential attributes (`adata`,
   *    `hmark`, `status`, `other`) from completed, un-pruned jobs.
   *    Preserves `jdata`, `udata`, and `jmark`. Marks stripped
   *    jobs with `pruned_at` for idempotency.
   * 4. **pruneTransient** — Deletes expired jobs with `entity IS NULL`
   *
   * @param options - Prune configuration
   * @returns Counts of deleted/stripped rows
   *
   * @example
   * ```typescript
   * import { Client as Postgres } from 'pg';
   * import { DBA } from '@hotmeshio/hotmesh';
   *
   * // Strip attributes from 'book' entities only
   * await DBA.prune({
   *   appId: 'myapp',
   *   connection: {
   *     class: Postgres,
   *     options: { connectionString: 'postgresql://usr:pwd@localhost:5432/db' }
   *   },
   *   jobs: false,
   *   streams: false,
   *   attributes: true,
   *   entities: ['book'],
   * });
   * ```
   *
   * @deprecated Use the guided retention methods: {@link DBA.surveyRetention}
   * to plan and {@link DBA.deleteRetentionBatch} to delete in bounded,
   * oldest-first batches. They run plain SQL with no deployed function or DDL.
   */
  static async prune(options: PruneOptions): Promise<PruneResult> {
    const schema = DBA.safeName(options.appId);
    const expire = options.expire ?? '7 days';
    const jobs = options.jobs ?? true;
    const streams = options.streams ?? true;
    const attributes = options.attributes ?? false;
    const entities = options.entities ?? null;
    const pruneTransient = options.pruneTransient ?? false;
    const keepHmark = options.keepHmark ?? false;

    // Per-table overrides (NULL = fall back to streams/expire in SQL)
    const engineStreams = options.engineStreams ?? null;
    const workerStreams = options.workerStreams ?? null;
    const engineStreamsExpire = options.engineStreamsExpire ?? null;
    const workerStreamsExpire = options.workerStreamsExpire ?? null;
    const signals = options.signals ?? true;

    await DBA.deploy(options.connection, options.appId);

    const { client, release } = await DBA.getClient(options.connection);
    try {
      const result = await client.query(
        `SELECT * FROM ${schema}.prune($1::interval, $2::boolean, $3::boolean, $4::boolean, $5::text[], $6::boolean, $7::boolean, $8::boolean, $9::boolean, $10::interval, $11::interval, $12::boolean)`,
        [
          expire, jobs, streams, attributes, entities, pruneTransient, keepHmark,
          engineStreams, workerStreams, engineStreamsExpire, workerStreamsExpire,
          signals,
        ],
      );
      const row = result.rows[0];
      return {
        jobs: Number(row.deleted_jobs),
        streams: Number(row.deleted_streams),
        engineStreams: Number(row.deleted_engine_streams),
        workerStreams: Number(row.deleted_worker_streams),
        attributes: Number(row.stripped_attributes),
        transient: Number(row.deleted_transient),
        marked: Number(row.marked_pruned),
        signals: Number(row.deleted_signals),
      };
    } finally {
      await release();
    }
  }

  /**
   * Lists app schemas that hold retention tables (`jobs`,
   * `engine_streams`, `worker_streams`).
   */
  static async discoverRetentionApps(
    client: PostgresClientType,
  ): Promise<RetentionApp[]> {
    return retention.discoverRetentionApps(client);
  }

  /**
   * Counts what a batch walk over each criteria would delete and keep,
   * by reason, in one read-only snapshot, with storage statistics and
   * database health. Deletes nothing.
   *
   * @example
   * ```typescript
   * const survey = await DBA.surveyRetention({
   *   appId: 'durable',
   *   client,
   *   criteria: [{ target: 'jobs', before: '2026-06-01T00:00:00Z' }],
   * });
   * ```
   */
  static async surveyRetention(
    options: SurveyRetentionOptions,
  ): Promise<RetentionSurvey> {
    return retention.surveyRetention(DBA.safeName(options.appId), options);
  }

  /**
   * Deletes one bounded batch of eligible rows, oldest first, in one
   * transaction with its own lock and statement timeouts. Pass the
   * returned `watermark` as `after` to continue. With `rehearse: true`
   * the transaction rolls back, which measures cost without deleting.
   *
   * @example
   * ```typescript
   * let after = null;
   * do {
   *   const batch = await DBA.deleteRetentionBatch({
   *     appId: 'durable', client, limit: 200, after,
   *     criteria: { target: 'jobs', before, asOf },
   *   });
   *   after = batch.watermark;
   *   if (batch.done) break;
   * } while (true);
   * ```
   */
  static async deleteRetentionBatch(
    options: DeleteRetentionBatchOptions,
  ): Promise<RetentionBatchResult> {
    return retention.deleteRetentionBatch(DBA.safeName(options.appId), options);
  }

  /**
   * Reads table sizes, dead rows and the oldest settled row for every
   * target using index probes and statistics only. Cheap enough for a
   * dashboard to call on every visit.
   */
  static async readRetentionOverview(
    options: ReadRetentionOverviewOptions,
  ): Promise<RetentionOverview> {
    return retention.readRetentionOverview(
      DBA.safeName(options.appId),
      options,
    );
  }

  /**
   * Reads the signals a caller checks between batches: engine backlog,
   * replication slot lag, sessions waiting on `blockerPid`, and dead
   * rows per target.
   */
  static async readRetentionPressure(
    options: ReadRetentionPressureOptions,
  ): Promise<RetentionPressure> {
    return retention.readRetentionPressure(
      DBA.safeName(options.appId),
      options,
    );
  }
}

export { DBA };
