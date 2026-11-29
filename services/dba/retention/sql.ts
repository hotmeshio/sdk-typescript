import {
  RetentionEscalationReference,
  RetentionTarget,
} from '../../../types/retention';

/**
 * SQL for retention. Identifiers come from `DBA.safeName` (lowercase
 * letters, digits, underscores) so interpolating them is safe; every
 * value is a bound parameter.
 */

export const RETENTION_TARGETS: RetentionTarget[] = [
  'jobs',
  'engine_streams',
  'worker_streams',
  'escalations',
];

/** Targets stored as tables inside each app schema. */
export const SCHEMA_TARGETS: RetentionTarget[] = [
  'jobs',
  'engine_streams',
  'worker_streams',
];

export const ESCALATIONS_TABLE = 'public.hmsh_escalations';

/** When an escalation ended; matches the expression of `idx_hmsh_esc_ended_at`. */
export const ENDED_AT = 'COALESCE(e.resolved_at, e.updated_at)';

/** Every state transition guards `status = 'pending'`, so ended rows are inert. */
const ENDED_STATUSES = `e.status <> 'pending' AND e.status IN ('resolved', 'cancelled', 'expired')`;

const SQL_NAME = /^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$/;

export const HISTOGRAM_BUCKETS = ['day', 'week', 'month'] as const;

/** Renders a timestamptz as ISO 8601 UTC with microseconds, so it round-trips exactly. */
export const iso = (column: string): string =>
  `to_char(${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`;

/** `hmsh:<app>:j:` for a job row, taken from its own key. */
const KEY_PREFIX = `substr(j.key, 1, strpos(j.key, ':j:') + 2)`;

/** The job id portion of a job key. */
const JOB_ID = `substr(j.key, strpos(j.key, ':j:') + 3)`;

/**
 * A job is in scope when it finished, its engine retention ended before
 * `asOf`, and it completed before `before`. `updated_at` records the last
 * status change, which for a finished job is its completion.
 *
 * @param before positional parameter holding the cutoff
 * @param asOf positional parameter holding the frozen instant
 */
export const jobsInScope = (before: string, asOf: string): string => `
  j.expired_at IS NOT NULL
  AND j.expired_at < ${asOf}::timestamptz
  AND j.updated_at < ${before}::timestamptz`;

/** True when the job's workflow has a pending escalation. */
export const pendingEscalation = (): string => `
  EXISTS (
    SELECT 1 FROM public.hmsh_escalations e
    WHERE e.workflow_id = ${JOB_ID} AND e.status = 'pending'
  )`;

/** True when the job's root or parent workflow is still running. */
export const openOrigin = (schema: string): string => `
  EXISTS (
    SELECT 1 FROM ${schema}.jobs p
    WHERE p.key = ANY (ARRAY[${KEY_PREFIX} || j.origin_id, ${KEY_PREFIX} || j.parent_id])
      AND p.expired_at IS NULL
      AND p.id <> j.id
  )`;

/** True when a protection keeps the job: a pending escalation or an open origin. */
export const jobProtected = (
  schema: string,
  hasEscalations: boolean,
): string =>
  hasEscalations
    ? `(${pendingEscalation()} OR ${openOrigin(schema)})`
    : `(${openOrigin(schema)})`;

/** The full eligibility predicate for jobs, protections included. */
export const jobsEligible = (
  schema: string,
  before: string,
  asOf: string,
  hasEscalations: boolean,
): string => `
  ${jobsInScope(before, asOf)}
  ${hasEscalations ? `AND NOT ${pendingEscalation()}` : ''}
  AND NOT ${openOrigin(schema)}`;

/**
 * A stream message is in scope when it was processed before `before`
 * (and before `asOf`), and is not dead-lettered unless asked.
 */
export const streamsEligible = (
  before: string,
  asOf: string,
  includeDeadLettered: string,
): string => `
  s.expired_at IS NOT NULL
  AND s.expired_at < ${before}::timestamptz
  AND s.expired_at < ${asOf}::timestamptz
  AND (${includeDeadLettered}::boolean OR s.dead_lettered_at IS NULL)`;

/** Continue after a job watermark (`expired_at`, `id`). */
export const jobsAfter = (at: string, id: string): string => `
  AND j.expired_at >= ${at}::timestamptz
  AND (j.expired_at > ${at}::timestamptz OR j.id > ${id}::uuid)`;

/** Continue after a stream watermark (`expired_at`, `stream_name`, `id`). */
export const streamsAfter = (
  at: string,
  stream: string,
  id: string,
): string => `
  AND s.expired_at >= ${at}::timestamptz
  AND (
    s.expired_at > ${at}::timestamptz
    OR (s.stream_name, s.id) > (${stream}::text, ${id}::bigint)
  )`;

/** An ended escalation of the app, ended before `before` and `asOf`. */
export const escalationsInScope = (
  app: string,
  before: string,
  asOf: string,
): string => `
  e.app_id = ${app}
  AND ${ENDED_STATUSES}
  AND ${ENDED_AT} < ${before}::timestamptz
  AND ${ENDED_AT} < ${asOf}::timestamptz`;

/** True when an outside table still names the escalation with an open reference. */
export const openReference = (
  references: RetentionEscalationReference[],
): string => {
  if (references.length === 0) return 'false';
  return references
    .map((r) => {
      for (const name of [r.table, r.column, r.openColumn]) {
        if (!SQL_NAME.test(name))
          throw new Error(`Invalid SQL name in escalation reference: ${name}`);
      }
      return `EXISTS (SELECT 1 FROM ${r.table} r WHERE r.${r.column} = e.id AND r.${r.openColumn} IS NULL)`;
    })
    .join(' OR ');
};

/** The full eligibility predicate for escalations, open references excluded. */
export const escalationsEligible = (
  app: string,
  before: string,
  asOf: string,
  references: RetentionEscalationReference[],
): string => `
  ${escalationsInScope(app, before, asOf)}
  AND NOT (${openReference(references)})`;

/** Continue after an escalation watermark (ended time, `id`). */
export const escalationsAfter = (at: string, id: string): string => `
  AND ${ENDED_AT} >= ${at}::timestamptz
  AND (${ENDED_AT} > ${at}::timestamptz OR e.id > ${id}::uuid)`;

/** Storage statistics summed across a table's partitions, or for the table itself. */
export const tableStatsSQL = `
  SELECT
    COALESCE(sum(GREATEST(s.n_live_tup, c.reltuples::bigint, 0)), 0)::bigint AS live_rows,
    COALESCE(sum(s.n_dead_tup), 0)::bigint AS dead_rows,
    COALESCE(sum(pg_total_relation_size(c.oid)), 0)::bigint AS total_bytes,
    COALESCE(sum(pg_indexes_size(c.oid)), 0)::bigint AS index_bytes,
    ${iso('max(s.last_autovacuum)')} AS last_autovacuum,
    ${iso('max(s.last_autoanalyze)')} AS last_autoanalyze
  FROM (
    -- Leaf partitions of a partitioned table, or the table itself when it
    -- has none. UNION keeps one row where a version lists the table as its
    -- own leaf.
    SELECT relid FROM pg_partition_tree($1::regclass) WHERE isleaf
    UNION
    SELECT $1::regclass AS relid
    WHERE (SELECT relkind FROM pg_class WHERE oid = $1::regclass) <> 'p'
  ) t
  JOIN pg_class c ON c.oid = t.relid
  LEFT JOIN pg_stat_user_tables s ON s.relid = t.relid`;

export const replicationSlotsSQL = `
  SELECT
    slot_name,
    plugin,
    active,
    CASE WHEN pg_is_in_recovery() THEN NULL
      ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), COALESCE(confirmed_flush_lsn, restart_lsn))
    END::bigint AS lag_bytes
  FROM pg_replication_slots
  ORDER BY slot_name`;

export const longTransactionsSQL = `
  SELECT
    pid,
    EXTRACT(EPOCH FROM (now() - xact_start))::int AS seconds,
    state,
    left(query, 200) AS query
  FROM pg_stat_activity
  WHERE xact_start < now() - interval '60 seconds'
    AND pid <> pg_backend_pid()
  ORDER BY xact_start
  LIMIT 10`;

export const backlogSQL = (schema: string): string => `
  SELECT
    (SELECT count(*) FROM ${schema}.engine_streams WHERE expired_at IS NULL)::bigint AS engine,
    (SELECT count(*) FROM ${schema}.worker_streams WHERE expired_at IS NULL)::bigint AS worker`;

export const discoverAppsSQL = `
  SELECT n.nspname AS schema, array_agg(c.relname::text ORDER BY c.relname) AS tables
  FROM pg_class c
  JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE c.relname = ANY ($1::text[])
    AND c.relkind IN ('p', 'r')
    AND NOT c.relispartition
  GROUP BY n.nspname
  ORDER BY n.nspname`;

/** The tables whose storage a target's rows occupy. */
export const tablesFor = (
  schema: string,
  target: RetentionTarget,
): string[] => {
  if (target === 'jobs') return [`${schema}.jobs`, `${schema}.jobs_attributes`];
  if (target === 'escalations') return [ESCALATIONS_TABLE];
  return [`${schema}.${target}`];
};
