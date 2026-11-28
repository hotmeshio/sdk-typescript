import {
  RetentionCriteria,
  RetentionHealth,
  RetentionHistogramBucket,
  RetentionSurvey,
  RetentionTableStats,
  RetentionTargetSurvey,
  SurveyRetentionOptions,
} from '../../../types/retention';
import { PostgresClientType } from '../../../types/postgres';

import {
  HISTOGRAM_BUCKETS,
  ENDED_AT,
  ESCALATIONS_TABLE,
  backlogSQL,
  escalationsEligible,
  escalationsInScope,
  iso,
  jobsEligible,
  longTransactionsSQL,
  openOrigin,
  openReference,
  pendingEscalation,
  streamsEligible,
  tablesFor,
} from './sql';
import {
  assertTarget,
  hasEscalationsTable,
  readReplicationSlots,
  readTableStats,
  readTablesStats,
  toNumber,
  withTransaction,
} from './session';

type Bucket = (typeof HISTOGRAM_BUCKETS)[number];

interface SurveyContext {
  client: PostgresClientType;
  appId: string;
  schema: string;
  asOf: string;
  bucket: Bucket;
  hasEscalations: boolean;
  exactAttributeJobs: number;
  attributeSampleJobs: number;
}

const toHistogram = (rows: any[]): RetentionHistogramBucket[] =>
  rows
    .filter((row) => row.bucket != null)
    .map((row) => ({ bucket: row.bucket, count: toNumber(row.count) }));

const bytesPerRow = (stats: RetentionTableStats): number =>
  stats.liveRows > 0 ? stats.totalBytes / stats.liveRows : 0;

/**
 * Counts what one walk over the criteria would delete and what it would
 * keep, in one repeatable-read snapshot, then reads database health.
 */
export async function surveyRetention(
  schema: string,
  options: SurveyRetentionOptions,
): Promise<RetentionSurvey> {
  const bucket = options.bucket ?? 'week';
  if (!HISTOGRAM_BUCKETS.includes(bucket)) {
    throw new Error(`bucket must be one of ${HISTOGRAM_BUCKETS.join(', ')}`);
  }
  options.criteria.forEach((c) => assertTarget(c.target));
  const { client } = options;

  // 1. Freeze the scope and count every target in one snapshot
  const { surveyedAt, targets } = await withTransaction(
    client,
    {
      readOnly: true,
      statementTimeoutMs: options.statementTimeoutMs ?? 120_000,
    },
    async () => {
      const { rows } = await client.query(`SELECT ${iso('now()')} AS now`);
      const now = rows[0].now as string;
      const context: SurveyContext = {
        client,
        appId: options.appId,
        schema,
        asOf: now,
        bucket,
        hasEscalations: await hasEscalationsTable(client),
        exactAttributeJobs: options.exactAttributeJobs ?? 5000,
        attributeSampleJobs: options.attributeSampleJobs ?? 500,
      };
      const surveyed: RetentionTargetSurvey[] = [];
      for (const criteria of options.criteria) {
        const scoped = { ...context, asOf: criteria.asOf ?? now };
        surveyed.push(await surveyTarget(scoped, criteria));
      }
      return { surveyedAt: now, targets: surveyed };
    },
  );

  // 2. Read health outside the snapshot so a denied view cannot abort it
  const health = await readHealth(client, schema);
  return { appId: options.appId, schema, surveyedAt, targets, health };
}

function surveyTarget(
  context: SurveyContext,
  criteria: RetentionCriteria,
): Promise<RetentionTargetSurvey> {
  if (criteria.target === 'jobs') return surveyJobs(context, criteria);
  if (criteria.target === 'escalations')
    return surveyEscalations(context, criteria);
  return surveyStreams(context, criteria);
}

async function surveyEscalations(
  context: SurveyContext,
  criteria: RetentionCriteria,
): Promise<RetentionTargetSurvey> {
  const { client, appId, asOf, bucket, hasEscalations } = context;
  if (!hasEscalations) {
    throw new Error(
      `${ESCALATIONS_TABLE} is missing; escalations cannot be surveyed`,
    );
  }
  const references = criteria.references ?? [];
  const params = [appId, criteria.before, asOf];

  // 1. Kept: still pending, ended after the cutoff, or named by an open reference
  const held = await client.query(
    `SELECT
       (SELECT count(*) FROM ${ESCALATIONS_TABLE} e
         WHERE e.app_id = $1 AND e.status = 'pending')::bigint AS pending,
       (SELECT count(*) FROM ${ESCALATIONS_TABLE} e
         WHERE e.app_id = $1 AND e.status <> 'pending'
           AND e.status IN ('resolved', 'cancelled', 'expired')
           AND ${ENDED_AT} >= $2::timestamptz)::bigint AS newer,
       (SELECT count(*) FROM ${ESCALATIONS_TABLE} e
         WHERE ${escalationsInScope('$1', '$2', '$3')}
           AND (${openReference(references)}))::bigint AS open_reference`,
    params,
  );

  // 2. Eligible: total, range, histogram, and roles in one pass
  const grouped = await client.query(
    `SELECT
       GROUPING(date_trunc('${bucket}', ${ENDED_AT}), e.role) AS grouping,
       ${iso(`date_trunc('${bucket}', ${ENDED_AT})`)} AS bucket,
       e.role,
       count(*)::bigint AS count,
       ${iso(`min(${ENDED_AT})`)} AS oldest,
       ${iso(`max(${ENDED_AT})`)} AS newest
     FROM ${ESCALATIONS_TABLE} e
     WHERE ${escalationsEligible('$1', '$2', '$3', references)}
     GROUP BY GROUPING SETS ((date_trunc('${bucket}', ${ENDED_AT})), (e.role), ())`,
    params,
  );
  const total = grouped.rows.find((row: any) => row.grouping === 3);
  const count = toNumber(total?.count);
  const tables = [await readTableStats(client, ESCALATIONS_TABLE)];

  return {
    target: 'escalations',
    before: criteria.before,
    asOf,
    includeDeadLettered: false,
    eligible: count,
    oldest: total?.oldest ?? null,
    newest: total?.newest ?? null,
    protected: {
      pending: toNumber(held.rows[0].pending),
      newerThanCutoffEnded: toNumber(held.rows[0].newer),
      openReference: toNumber(held.rows[0].open_reference),
    },
    histogram: toHistogram(
      grouped.rows
        .filter((row: any) => row.grouping === 1)
        .sort((a: any, b: any) => a.bucket.localeCompare(b.bucket)),
    ),
    byRole: grouped.rows
      .filter((row: any) => row.grouping === 2)
      .map((row: any) => ({
        entity: row.role ?? null,
        count: toNumber(row.count),
      }))
      .sort((a, b) => b.count - a.count)
      .slice(0, 20),
    estimatedBytes: Math.round(bytesPerRow(tables[0]) * count),
    tables,
  };
}

async function surveyJobs(
  context: SurveyContext,
  criteria: RetentionCriteria,
): Promise<RetentionTargetSurvey> {
  const { client, schema, asOf, bucket, hasEscalations } = context;
  const params = [criteria.before, asOf];

  // 1. Jobs kept because they are running or inside engine retention
  const held = await client.query(
    `SELECT
       (SELECT count(*) FROM ${schema}.jobs WHERE expired_at IS NULL)::bigint AS open,
       (SELECT count(*) FROM ${schema}.jobs WHERE expired_at >= $1::timestamptz)::bigint AS in_retention`,
    [asOf],
  );

  // 2. Past retention: split by cutoff, then by protection
  const escalation = hasEscalations ? pendingEscalation() : 'false';
  const split = await client.query(
    `SELECT
       count(*) FILTER (WHERE NOT before_cutoff)::bigint AS newer,
       count(*) FILTER (WHERE before_cutoff AND escalated)::bigint AS pending_escalation,
       count(*) FILTER (WHERE before_cutoff AND NOT escalated AND origin_open)::bigint AS open_origin
     FROM (
       SELECT
         j.updated_at < $1::timestamptz AS before_cutoff,
         CASE WHEN j.updated_at < $1::timestamptz THEN ${escalation} ELSE false END AS escalated,
         CASE WHEN j.updated_at < $1::timestamptz THEN ${openOrigin(schema)} ELSE false END AS origin_open
       FROM ${schema}.jobs j
       WHERE j.expired_at IS NOT NULL AND j.expired_at < $2::timestamptz
     ) classified`,
    params,
  );

  // 3. Eligible jobs: total, range, histogram, and entities in one pass
  const eligible = jobsEligible(schema, '$1', '$2', hasEscalations);
  const grouped = await client.query(
    `SELECT
       GROUPING(date_trunc('${bucket}', j.updated_at), j.entity) AS grouping,
       ${iso(`date_trunc('${bucket}', j.updated_at)`)} AS bucket,
       j.entity,
       count(*)::bigint AS count,
       ${iso('min(j.updated_at)')} AS oldest,
       ${iso('max(j.updated_at)')} AS newest
     FROM ${schema}.jobs j
     WHERE ${eligible}
     GROUP BY GROUPING SETS ((date_trunc('${bucket}', j.updated_at)), (j.entity), ())`,
    params,
  );
  const total = grouped.rows.find((row: any) => row.grouping === 3);
  const count = toNumber(total?.count);
  const byEntity = grouped.rows
    .filter((row: any) => row.grouping === 2)
    .map((row: any) => ({
      entity: row.entity ?? null,
      count: toNumber(row.count),
    }))
    .sort((a, b) => b.count - a.count)
    .slice(0, 20);

  // 4. Attribute rows that leave with the jobs
  const attributes = await estimateAttributes(context, criteria, count);

  // 5. Storage those rows hold
  const tables = await readTablesStats(client, tablesFor(schema, 'jobs'));
  const estimatedBytes = Math.round(
    bytesPerRow(tables[0]) * count + bytesPerRow(tables[1]) * attributes.rows,
  );

  return {
    target: 'jobs',
    before: criteria.before,
    asOf,
    includeDeadLettered: false,
    eligible: count,
    oldest: total?.oldest ?? null,
    newest: total?.newest ?? null,
    protected: {
      open: toNumber(held.rows[0].open),
      inRetention: toNumber(held.rows[0].in_retention),
      newerThanCutoff: toNumber(split.rows[0].newer),
      pendingEscalation: toNumber(split.rows[0].pending_escalation),
      openOrigin: toNumber(split.rows[0].open_origin),
    },
    histogram: toHistogram(
      grouped.rows
        .filter((row: any) => row.grouping === 1)
        .sort((a: any, b: any) => a.bucket.localeCompare(b.bucket)),
    ),
    byEntity,
    attributes,
    estimatedBytes,
    tables,
  };
}

async function estimateAttributes(
  context: SurveyContext,
  criteria: RetentionCriteria,
  eligibleJobs: number,
): Promise<NonNullable<RetentionTargetSurvey['attributes']>> {
  if (eligibleJobs === 0) {
    return { rows: 0, exact: true, perJob: 0, sampled: 0 };
  }
  const { client, schema, asOf, hasEscalations } = context;
  const exact = eligibleJobs <= context.exactAttributeJobs;
  const sampleLimit = exact ? eligibleJobs : context.attributeSampleJobs;
  const { rows } = await client.query(
    `SELECT count(*)::bigint AS rows, count(DISTINCT v.id)::bigint AS jobs
     FROM (
       SELECT j.id FROM ${schema}.jobs j
       WHERE ${jobsEligible(schema, '$1', '$2', hasEscalations)}
       ORDER BY j.expired_at, j.id
       LIMIT $3
     ) v
     LEFT JOIN ${schema}.jobs_attributes a ON a.job_id = v.id`,
    [criteria.before, asOf, sampleLimit],
  );
  const counted = toNumber(rows[0].rows);
  const sampled = toNumber(rows[0].jobs);
  const perJob = sampled > 0 ? counted / sampled : 0;
  return {
    rows: exact ? counted : Math.round(perJob * eligibleJobs),
    exact,
    perJob: Math.round(perJob * 10) / 10,
    sampled,
  };
}

async function surveyStreams(
  context: SurveyContext,
  criteria: RetentionCriteria,
): Promise<RetentionTargetSurvey> {
  const { client, schema, asOf, bucket } = context;
  const table = `${schema}.${criteria.target}`;
  const includeDeadLettered = criteria.includeDeadLettered === true;
  const params = [criteria.before, asOf, includeDeadLettered];

  // 1. Messages kept: unprocessed, processed after the cutoff, dead-lettered
  const held = await client.query(
    `SELECT
       (SELECT count(*) FROM ${table} WHERE expired_at IS NULL)::bigint AS unprocessed,
       (SELECT count(*) FROM ${table}
         WHERE expired_at IS NOT NULL AND expired_at >= $1::timestamptz)::bigint AS newer,
       (SELECT count(*) FROM ${table}
         WHERE expired_at IS NOT NULL AND expired_at < $1::timestamptz
           AND expired_at < $2::timestamptz
           AND dead_lettered_at IS NOT NULL AND NOT $3::boolean)::bigint AS dead_lettered`,
    params,
  );

  // 2. Eligible messages: total, range, histogram in one pass
  const grouped = await client.query(
    `SELECT
       GROUPING(date_trunc('${bucket}', s.expired_at)) AS grouping,
       ${iso(`date_trunc('${bucket}', s.expired_at)`)} AS bucket,
       count(*)::bigint AS count,
       ${iso('min(s.expired_at)')} AS oldest,
       ${iso('max(s.expired_at)')} AS newest
     FROM ${table} s
     WHERE ${streamsEligible('$1', '$2', '$3')}
     GROUP BY GROUPING SETS ((date_trunc('${bucket}', s.expired_at)), ())`,
    params,
  );
  const total = grouped.rows.find((row: any) => row.grouping === 1);
  const count = toNumber(total?.count);
  const tables = [await readTableStats(client, table)];

  return {
    target: criteria.target,
    before: criteria.before,
    asOf,
    includeDeadLettered,
    eligible: count,
    oldest: total?.oldest ?? null,
    newest: total?.newest ?? null,
    protected: {
      unprocessed: toNumber(held.rows[0].unprocessed),
      newerThanCutoffMessages: toNumber(held.rows[0].newer),
      deadLettered: toNumber(held.rows[0].dead_lettered),
    },
    histogram: toHistogram(
      grouped.rows
        .filter((row: any) => row.grouping === 0)
        .sort((a: any, b: any) => a.bucket.localeCompare(b.bucket)),
    ),
    estimatedBytes: Math.round(bytesPerRow(tables[0]) * count),
    tables,
  };
}

async function readHealth(
  client: PostgresClientType,
  schema: string,
): Promise<RetentionHealth> {
  const version = await client.query('SHOW server_version');
  const backlog = await client.query(backlogSQL(schema));
  const replicationSlots = await readReplicationSlots(client);
  const longTransactions = await readLongTransactions(client);
  return {
    serverVersion: version.rows[0].server_version,
    backlog: {
      engine: toNumber(backlog.rows[0].engine),
      worker: toNumber(backlog.rows[0].worker),
    },
    replicationSlots,
    longTransactions,
  };
}

async function readLongTransactions(
  client: PostgresClientType,
): Promise<RetentionHealth['longTransactions']> {
  try {
    const { rows } = await client.query(longTransactionsSQL);
    return rows.map((row: any) => ({
      pid: Number(row.pid),
      seconds: Number(row.seconds),
      state: row.state ?? null,
      query: row.query ?? null,
    }));
  } catch {
    return null;
  }
}
