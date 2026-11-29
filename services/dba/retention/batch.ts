import {
  DeleteRetentionBatchOptions,
  RetentionBatchResult,
  RetentionWatermark,
} from '../../../types/retention';
import { PostgresClientType } from '../../../types/postgres';

import {
  ENDED_AT,
  ESCALATIONS_TABLE,
  escalationsAfter,
  escalationsEligible,
  iso,
  jobProtected,
  jobsAfter,
  jobsInScope,
  streamsAfter,
  streamsEligible,
} from './sql';
import {
  assertPositiveInt,
  assertTarget,
  hasEscalationsTable,
  toNumber,
  withTransaction,
} from './session';

const MAX_BATCH = 100_000;

interface BatchOutcome {
  deleted: number;
  attributesDeleted: number;
  watermark: RetentionWatermark | null;
  visited: number;
}

/**
 * Deletes one bounded batch, oldest first, in a single transaction.
 * Jobs are locked, their attributes deleted in one statement, then the
 * jobs themselves. With `rehearse` the transaction rolls back.
 */
export async function deleteRetentionBatch(
  schema: string,
  options: DeleteRetentionBatchOptions,
): Promise<RetentionBatchResult> {
  const { client, criteria, limit } = options;
  assertTarget(criteria.target);
  assertPositiveInt('limit', limit, MAX_BATCH);
  const minimumAgeDays = options.minimumAgeDays ?? 0;
  if (!Number.isInteger(minimumAgeDays) || minimumAgeDays < 0) {
    throw new Error(
      `minimumAgeDays must be a whole number of days, 0 or more; received ${minimumAgeDays}`,
    );
  }
  if (!criteria.asOf) {
    throw new Error(
      'criteria.asOf is required so every batch shares one frozen scope',
    );
  }
  const rehearse = options.rehearse === true;
  const hasEscalations =
    criteria.target === 'jobs' || criteria.target === 'escalations'
      ? await hasEscalationsTable(client)
      : false;
  if (criteria.target === 'escalations' && !hasEscalations) {
    throw new Error(
      `${ESCALATIONS_TABLE} is missing; escalations cannot be deleted`,
    );
  }

  const started = performance.now();
  const outcome = await withTransaction(
    client,
    {
      lockTimeoutMs: options.lockTimeoutMs ?? 2000,
      statementTimeoutMs: options.statementTimeoutMs ?? 30_000,
      rollback: rehearse,
    },
    () =>
      criteria.target === 'jobs'
        ? deleteJobs(client, schema, options, hasEscalations)
        : criteria.target === 'escalations'
          ? deleteEscalations(client, options)
          : deleteStreamMessages(client, schema, options),
  );

  return {
    target: criteria.target,
    deleted: outcome.deleted,
    attributesDeleted: outcome.attributesDeleted,
    watermark: outcome.watermark ?? options.after ?? null,
    done: outcome.visited < limit,
    rehearsed: rehearse,
    ms: Math.round(performance.now() - started),
  };
}

async function deleteJobs(
  client: PostgresClientType,
  schema: string,
  options: DeleteRetentionBatchOptions,
  hasEscalations: boolean,
): Promise<BatchOutcome> {
  const { criteria, after, limit } = options;
  const params: unknown[] = [
    criteria.before,
    criteria.asOf,
    limit,
    options.minimumAgeDays ?? 0,
  ];
  const keyset = after ? jobsAfter('$5', '$6') : '';
  if (after) params.push(after.at, after.id);

  // 1. Take the oldest jobs in scope first, so a batch reads only its window
  // 2. Check protections on that window, then lock the unprotected rows;
  //    rows another session holds are skipped
  const { rows } = await client.query(
    `WITH candidates AS MATERIALIZED (
       SELECT j.id, j.key, j.origin_id, j.parent_id, j.expired_at
       FROM ${schema}.jobs j
       WHERE ${jobsInScope('$1', '$2')}
         AND j.updated_at < now() - ($4::int * interval '1 day')
       ${keyset}
       ORDER BY j.expired_at, j.id
       LIMIT $3
     ),
     checked AS MATERIALIZED (
       SELECT j.id, j.expired_at, ${jobProtected(schema, hasEscalations)} AS protected
       FROM candidates j
     ),
     locked AS MATERIALIZED (
       SELECT j.id FROM ${schema}.jobs j
       WHERE j.id IN (SELECT id FROM checked WHERE NOT protected)
       FOR UPDATE OF j SKIP LOCKED
     )
     SELECT c.id::text AS id, ${iso('c.expired_at')} AS at,
       c.id IN (SELECT id FROM locked) AS locked
     FROM checked c
     ORDER BY c.expired_at, c.id`,
    params,
  );
  if (rows.length === 0) {
    return { deleted: 0, attributesDeleted: 0, watermark: null, visited: 0 };
  }

  // 3. Attributes in one statement, then the jobs
  const ids = rows.filter((row: any) => row.locked).map((row: any) => row.id);
  let attributesDeleted = 0;
  let deleted = 0;
  if (ids.length > 0) {
    const attributes = await client.query(
      `DELETE FROM ${schema}.jobs_attributes WHERE job_id = ANY ($1::uuid[])`,
      [ids],
    );
    const jobs = await client.query(
      `DELETE FROM ${schema}.jobs WHERE id = ANY ($1::uuid[])`,
      [ids],
    );
    attributesDeleted = toNumber(attributes.rowCount);
    deleted = toNumber(jobs.rowCount);
  }

  // 4. The watermark passes the whole window, protected rows included
  const last = rows[rows.length - 1];
  return {
    deleted,
    attributesDeleted,
    watermark: { at: last.at, id: last.id },
    visited: rows.length,
  };
}

async function deleteEscalations(
  client: PostgresClientType,
  options: DeleteRetentionBatchOptions,
): Promise<BatchOutcome> {
  const { criteria, after, limit } = options;
  const params: unknown[] = [
    options.appId,
    criteria.before,
    criteria.asOf,
    limit,
    options.minimumAgeDays ?? 0,
  ];
  const keyset = after ? escalationsAfter('$6', '$7') : '';
  if (after) params.push(after.at, after.id);

  // 1. Lock the oldest ended escalations; rows another session holds are skipped
  const { rows } = await client.query(
    `SELECT e.id::text AS id, ${iso(ENDED_AT)} AS at
     FROM ${ESCALATIONS_TABLE} e
     WHERE ${escalationsEligible('$1', '$2', '$3', criteria.references ?? [])}
       AND ${ENDED_AT} < now() - ($5::int * interval '1 day')
     ${keyset}
     ORDER BY ${ENDED_AT}, e.id
     LIMIT $4
     FOR UPDATE OF e SKIP LOCKED`,
    params,
  );
  if (rows.length === 0) {
    return { deleted: 0, attributesDeleted: 0, watermark: null, visited: 0 };
  }

  // 2. Delete the locked rows, still ended
  const deleted = await client.query(
    `DELETE FROM ${ESCALATIONS_TABLE}
     WHERE id = ANY ($1::uuid[]) AND status <> 'pending'`,
    [rows.map((row: any) => row.id)],
  );
  const last = rows[rows.length - 1];
  return {
    deleted: toNumber(deleted.rowCount),
    attributesDeleted: 0,
    watermark: { at: last.at, id: last.id },
    visited: rows.length,
  };
}

async function deleteStreamMessages(
  client: PostgresClientType,
  schema: string,
  options: DeleteRetentionBatchOptions,
): Promise<BatchOutcome> {
  const { criteria, after, limit } = options;
  const table = `${schema}.${criteria.target}`;
  const params: unknown[] = [
    criteria.before,
    criteria.asOf,
    criteria.includeDeadLettered === true,
    limit,
    options.minimumAgeDays ?? 0,
  ];
  const keyset = after ? streamsAfter('$6', '$7', '$8') : '';
  if (after) params.push(after.at, after.stream ?? '', after.id);

  const { rows } = await client.query(
    `WITH visited AS (
       SELECT s.stream_name, s.id, s.expired_at
       FROM ${table} s
       WHERE ${streamsEligible('$1', '$2', '$3')}
         AND s.expired_at < now() - ($5::int * interval '1 day')
       ${keyset}
       ORDER BY s.expired_at, s.stream_name, s.id
       LIMIT $4
     ),
     removed AS (
       DELETE FROM ${table} t
       USING visited v
       WHERE t.stream_name = v.stream_name AND t.id = v.id
       RETURNING 1
     ),
     last AS (
       SELECT ${iso('expired_at')} AS at, stream_name, id::text AS id
       FROM visited
       ORDER BY expired_at DESC, stream_name DESC, id DESC
       LIMIT 1
     )
     SELECT
       (SELECT count(*) FROM removed)::bigint AS deleted,
       (SELECT count(*) FROM visited)::bigint AS visited,
       last.at, last.stream_name, last.id
     FROM (SELECT 1) one
     LEFT JOIN last ON true`,
    params,
  );
  const row = rows[0];
  return {
    deleted: toNumber(row.deleted),
    attributesDeleted: 0,
    watermark: row.at
      ? { at: row.at, id: row.id, stream: row.stream_name }
      : null,
    visited: toNumber(row.visited),
  };
}
