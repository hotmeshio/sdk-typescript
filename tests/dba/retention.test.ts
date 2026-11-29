import { describe, it, expect, beforeAll, beforeEach, afterAll } from 'vitest';
import { Client as Postgres } from 'pg';

import config from '../$setup/config';
import { guid, sleepFor } from '../../modules/utils';
import { DBA } from '../../services/dba';
import { PostgresConnection } from '../../services/connector/providers/postgres';
import { HotMesh } from '../../services/hotmesh';
import { RetentionWatermark } from '../../types/retention';

const appId = 'dbaretention';
const schema = DBA.safeName(appId);
const OTHER_APP = 'dbaretentionother';

const postgres_options = {
  user: config.POSTGRES_USER,
  host: config.POSTGRES_HOST,
  database: config.POSTGRES_DB,
  password: config.POSTGRES_PASSWORD,
  port: config.POSTGRES_PORT,
};

const connection = { class: Postgres, options: postgres_options };

/** Ages are days before the database clock. */
interface JobSeed {
  jid: string;
  completedDaysAgo?: number;
  retentionEndsDaysAgo?: number;
  origin?: string;
  entity?: string;
  attributes?: number;
}

describe('DBA | retention | Postgres', () => {
  let client: any;
  let other: any;
  let before: string;

  beforeAll(async () => {
    client = (
      await PostgresConnection.connect(guid(), Postgres, postgres_options)
    ).getClient();
    other = (
      await PostgresConnection.connect(guid(), Postgres, postgres_options)
    ).getClient();
    const hotMesh = await HotMesh.init({
      appId,
      logLevel: 'error',
      engine: { connection },
    });
    await sleepFor(3000);
    await hotMesh.stop();
  }, 30_000);

  afterAll(async () => {
    await PostgresConnection.disconnectAll();
  }, 10_000);

  beforeEach(async () => {
    await client.query(
      `TRUNCATE ${schema}.jobs_attributes, ${schema}.jobs, ${schema}.engine_streams, ${schema}.worker_streams`,
    );
    await client.query(
      `DELETE FROM public.hmsh_escalations WHERE app_id = ANY ($1::text[])`,
      [[appId, OTHER_APP]],
    );
    await client.query(
      `CREATE TABLE IF NOT EXISTS ${schema}.test_waits (escalation_id uuid, delivered_at timestamptz)`,
    );
    await client.query(`TRUNCATE ${schema}.test_waits`);
    const { rows } = await client.query(
      `SELECT to_char((now() - interval '60 days') AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS before`,
    );
    before = rows[0].before;
  });

  const seedJob = async (seed: JobSeed): Promise<string> => {
    const completed =
      seed.completedDaysAgo == null
        ? null
        : `now() - interval '${seed.completedDaysAgo} days'`;
    const expires =
      seed.retentionEndsDaysAgo == null
        ? 'NULL'
        : `now() - interval '${seed.retentionEndsDaysAgo} days'`;
    const { rows } = await client.query(
      `INSERT INTO ${schema}.jobs (key, entity, origin_id, parent_id, status, updated_at, expired_at)
       VALUES ($1, $2, $3, $4, $5, ${completed ?? 'now()'}, ${expires})
       RETURNING id`,
      [
        `hmsh:${appId}:j:${seed.jid}`,
        seed.entity ?? 'order',
        seed.origin ?? seed.jid,
        seed.jid,
        completed ? 0 : 1,
      ],
    );
    const id = rows[0].id;
    for (let i = 0; i < (seed.attributes ?? 3); i++) {
      await client.query(
        `INSERT INTO ${schema}.jobs_attributes (job_id, symbol, dimension, value, type)
         VALUES ($1, $2, '', 'v', 'adata')`,
        [id, `s${i}`],
      );
    }
    return id;
  };

  /** A finished job 90 days out with retention over 60 days ago. */
  const seedOldJob = (jid: string, extra: Partial<JobSeed> = {}) =>
    seedJob({ jid, completedDaysAgo: 90, retentionEndsDaysAgo: 60, ...extra });

  const seedMessage = async (
    table: 'engine_streams' | 'worker_streams',
    processedDaysAgo: number | null,
    deadLettered = false,
  ) => {
    await client.query(
      `INSERT INTO ${schema}.${table} (stream_name, message, expired_at, dead_lettered_at)
       VALUES ('stream-a', '{}', ${processedDaysAgo == null ? 'NULL' : `now() - interval '${processedDaysAgo} days'`},
               ${deadLettered ? 'now()' : 'NULL'})`,
    );
  };

  const jobCount = async () =>
    Number((await client.query(`SELECT count(*) FROM ${schema}.jobs`)).rows[0].count);

  const asOfNow = async () =>
    (
      await client.query(
        `SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS now`,
      )
    ).rows[0].now as string;

  it('discovers app schemas that hold retention tables', async () => {
    const apps = await DBA.discoverRetentionApps(client);
    const app = apps.find((a) => a.schema === schema);
    expect(app?.tables.sort()).toEqual(['engine_streams', 'escalations', 'jobs', 'worker_streams']);
  });

  it('classifies jobs into eligible and kept by reason', async () => {
    await seedOldJob('old-a', { entity: 'order', attributes: 4 });
    await seedOldJob('old-b', { entity: 'printer', attributes: 2 });
    await seedJob({ jid: 'running' });
    await seedJob({ jid: 'recent', completedDaysAgo: 5, retentionEndsDaysAgo: -25 });
    await seedJob({ jid: 'newer', completedDaysAgo: 40, retentionEndsDaysAgo: 10 });
    await seedOldJob('escalated');
    await client.query(
      `INSERT INTO public.hmsh_escalations (namespace, app_id, workflow_id, status)
       VALUES ('hmsh', $1, 'escalated', 'pending')`,
      [appId],
    );
    await seedJob({ jid: 'root' });
    await seedOldJob('child', { origin: 'root' });

    const survey = await DBA.surveyRetention({
      appId,
      client,
      criteria: [{ target: 'jobs', before }],
    });
    const jobs = survey.targets[0];

    expect(jobs.eligible).toBe(2);
    expect(jobs.protected).toEqual({
      open: 2,
      inRetention: 1,
      newerThanCutoff: 1,
      pendingEscalation: 1,
      openOrigin: 1,
    });
    expect(jobs.attributes).toMatchObject({ rows: 6, exact: true, sampled: 2 });
    expect(jobs.byEntity?.map((e) => e.entity).sort()).toEqual(['order', 'printer']);
    expect(jobs.histogram.reduce((sum, b) => sum + b.count, 0)).toBe(2);
    expect(new Date(jobs.newest!).getTime()).toBeLessThan(new Date(before).getTime());
    expect(survey.health.backlog).toEqual({ engine: 0, worker: 0 });
  });

  it('projects attribute rows from a sample above the exact threshold', async () => {
    for (let i = 0; i < 4; i++) await seedOldJob(`job-${i}`, { attributes: 5 });
    const survey = await DBA.surveyRetention({
      appId,
      client,
      criteria: [{ target: 'jobs', before }],
      exactAttributeJobs: 1,
      attributeSampleJobs: 2,
    });
    expect(survey.targets[0].attributes).toEqual({
      rows: 20,
      exact: false,
      perJob: 5,
      sampled: 2,
    });
  });

  it('classifies stream messages and keeps dead letters by default', async () => {
    await seedMessage('engine_streams', 90);
    await seedMessage('engine_streams', 90, true);
    await seedMessage('engine_streams', 10);
    await seedMessage('engine_streams', null);

    const [kept, included] = await Promise.all([
      DBA.surveyRetention({ appId, client, criteria: [{ target: 'engine_streams', before }] }),
      DBA.surveyRetention({
        appId,
        client,
        criteria: [{ target: 'engine_streams', before, includeDeadLettered: true }],
      }),
    ]);
    expect(kept.targets[0].eligible).toBe(1);
    expect(kept.targets[0].protected).toEqual({
      unprocessed: 1,
      newerThanCutoffMessages: 1,
      deadLettered: 1,
    });
    expect(included.targets[0].eligible).toBe(2);
    expect(kept.health.backlog.engine).toBe(1);
  });

  it('walks jobs oldest first in bounded batches and keeps protected rows', async () => {
    for (let i = 0; i < 5; i++) {
      await seedJob({ jid: `old-${i}`, completedDaysAgo: 100 - i, retentionEndsDaysAgo: 70 - i });
    }
    await seedJob({ jid: 'running' });
    await seedJob({ jid: 'newer', completedDaysAgo: 40, retentionEndsDaysAgo: 10 });
    const asOf = await asOfNow();

    const first = await DBA.deleteRetentionBatch({
      appId, client, limit: 2, criteria: { target: 'jobs', before, asOf },
    });
    expect(first).toMatchObject({ deleted: 2, attributesDeleted: 6, done: false, rehearsed: false });

    let after: RetentionWatermark | null = first.watermark;
    let deleted = first.deleted;
    let done = false;
    while (!done) {
      const next = await DBA.deleteRetentionBatch({
        appId, client, limit: 2, after, criteria: { target: 'jobs', before, asOf },
      });
      deleted += next.deleted;
      after = next.watermark;
      done = next.done;
    }
    expect(deleted).toBe(5);
    expect(await jobCount()).toBe(2);
    const attributes = await client.query(`SELECT count(*) FROM ${schema}.jobs_attributes`);
    expect(Number(attributes.rows[0].count)).toBe(6);
  });

  it('rolls back a rehearsal and reports what it would delete', async () => {
    await seedOldJob('old-a');
    await seedOldJob('old-b');
    const batch = await DBA.deleteRetentionBatch({
      appId, client, limit: 10, rehearse: true,
      criteria: { target: 'jobs', before, asOf: await asOfNow() },
    });
    expect(batch).toMatchObject({ deleted: 2, attributesDeleted: 6, done: true, rehearsed: true });
    expect(await jobCount()).toBe(2);
  });

  it('honors the frozen asOf for jobs whose retention ends later', async () => {
    await seedJob({ jid: 'ends-soon', completedDaysAgo: 90, retentionEndsDaysAgo: 1 });
    const { rows } = await client.query(
      `SELECT to_char((now() - interval '2 days') AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS as_of`,
    );
    const batch = await DBA.deleteRetentionBatch({
      appId, client, limit: 10, criteria: { target: 'jobs', before, asOf: rows[0].as_of },
    });
    expect(batch.deleted).toBe(0);
    expect(await jobCount()).toBe(1);
  });

  it('skips jobs another session holds', async () => {
    const lockedId = await seedOldJob('locked');
    await seedOldJob('free');
    await other.query('BEGIN');
    await other.query(`SELECT 1 FROM ${schema}.jobs WHERE id = $1 FOR UPDATE`, [lockedId]);
    try {
      const batch = await DBA.deleteRetentionBatch({
        appId, client, limit: 10, criteria: { target: 'jobs', before, asOf: await asOfNow() },
      });
      expect(batch.deleted).toBe(1);
    } finally {
      await other.query('ROLLBACK');
    }
    expect(await jobCount()).toBe(1);
  });

  it('passes a window of protected jobs and deletes the eligible ones behind it', async () => {
    await seedJob({ jid: 'root' });
    for (let i = 0; i < 3; i++) {
      await seedJob({ jid: `child-${i}`, origin: 'root', completedDaysAgo: 100 - i, retentionEndsDaysAgo: 70 - i });
    }
    await seedOldJob('free');
    const criteria = { target: 'jobs' as const, before, asOf: await asOfNow() };

    const first = await DBA.deleteRetentionBatch({ appId, client, limit: 2, criteria });
    expect(first).toMatchObject({ deleted: 0, attributesDeleted: 0, done: false });
    expect(first.watermark).not.toBeNull();

    const second = await DBA.deleteRetentionBatch({
      appId, client, limit: 2, after: first.watermark, criteria,
    });
    expect(second).toMatchObject({ deleted: 1, attributesDeleted: 3, done: false });

    const third = await DBA.deleteRetentionBatch({
      appId, client, limit: 2, after: second.watermark, criteria,
    });
    expect(third).toMatchObject({ deleted: 0, done: true });
    expect(await jobCount()).toBe(4);
  });

  it('walks stream messages with a watermark and keeps dead letters', async () => {
    for (let i = 0; i < 5; i++) await seedMessage('worker_streams', 90 + i);
    await seedMessage('worker_streams', 90, true);
    await seedMessage('worker_streams', null);
    const asOf = await asOfNow();
    let after: RetentionWatermark | null = null;
    let deleted = 0;
    let batches = 0;
    let done = false;
    while (!done) {
      const batch = await DBA.deleteRetentionBatch({
        appId, client, limit: 2, after, criteria: { target: 'worker_streams', before, asOf },
      });
      deleted += batch.deleted;
      after = batch.watermark;
      done = batch.done;
      batches++;
    }
    expect(deleted).toBe(5);
    expect(batches).toBe(3);
    const left = await client.query(`SELECT count(*) FROM ${schema}.worker_streams`);
    expect(Number(left.rows[0].count)).toBe(2);
  });

  it('reads pressure signals', async () => {
    await seedMessage('engine_streams', null);
    await seedMessage('worker_streams', null);
    const { rows } = await client.query('SELECT pg_backend_pid() AS pid');
    const pressure = await DBA.readRetentionPressure({ appId, client, blockerPid: rows[0].pid });
    expect(pressure.backlog).toEqual({ engine: 1, worker: 1 });
    expect(pressure.blockedSessions).toBe(0);
    expect(Object.keys(pressure.deadRows).sort()).toEqual(['engine_streams', 'escalations', 'jobs', 'worker_streams']);
    expect(typeof pressure.readAt).toBe('string');
  });

  it('reads an overview from indexes and statistics', async () => {
    await seedOldJob('old-a');
    await seedJob({ jid: 'running' });
    await seedMessage('worker_streams', 90);
    await seedMessage('worker_streams', null);
    const overview = await DBA.readRetentionOverview({ appId, client });
    const byTarget = Object.fromEntries(overview.targets.map((t) => [t.target, t]));
    expect(Object.keys(byTarget).sort()).toEqual(['engine_streams', 'escalations', 'jobs', 'worker_streams']);
    expect(byTarget.jobs.oldest).not.toBeNull();
    expect(byTarget.jobs.tables.map((t) => t.table)).toEqual([`${schema}.jobs`, `${schema}.jobs_attributes`]);
    expect(byTarget.worker_streams.oldest).not.toBeNull();
    expect(byTarget.engine_streams.oldest).toBeNull();
    expect(byTarget.escalations.tables[0].totalBytes).toBeGreaterThan(0);
    expect(byTarget.jobs.tables[0].totalBytes).toBeGreaterThan(0);
    expect(overview.backlog).toEqual({ engine: 0, worker: 1 });
  });

  it('keeps rows younger than minimumAgeDays whatever before says', async () => {
    await seedJob({ jid: 'young', completedDaysAgo: 10, retentionEndsDaysAgo: 5 });
    await seedMessage('worker_streams', 10);
    const asOf = await asOfNow();
    const guarded = { appId, client, limit: 10, minimumAgeDays: 30 };
    const jobs = await DBA.deleteRetentionBatch({ ...guarded, criteria: { target: 'jobs', before: asOf, asOf } });
    const messages = await DBA.deleteRetentionBatch({ ...guarded, criteria: { target: 'worker_streams', before: asOf, asOf } });
    expect([jobs.deleted, messages.deleted]).toEqual([0, 0]);

    const allowed = { appId, client, limit: 10, minimumAgeDays: 7 };
    expect((await DBA.deleteRetentionBatch({ ...allowed, criteria: { target: 'jobs', before: asOf, asOf } })).deleted).toBe(1);
    expect((await DBA.deleteRetentionBatch({ ...allowed, criteria: { target: 'worker_streams', before: asOf, asOf } })).deleted).toBe(1);
  });

  it('refuses a minimumAgeDays that is not a whole number of days', async () => {
    const asOf = await asOfNow();
    await expect(
      DBA.deleteRetentionBatch({ appId, client, limit: 1, minimumAgeDays: -1, criteria: { target: 'jobs', before, asOf } }),
    ).rejects.toThrow(/minimumAgeDays/);
  });

  /** An escalation row for the app; `endedDaysAgo` null leaves it pending. */
  const seedEscalation = async (
    endedDaysAgo: number | null,
    extra: { status?: string; app?: string; role?: string } = {},
  ): Promise<string> => {
    const status = extra.status ?? (endedDaysAgo == null ? 'pending' : 'resolved');
    const ended = endedDaysAgo == null ? 'NULL' : `now() - interval '${endedDaysAgo} days'`;
    const { rows } = await client.query(
      `INSERT INTO public.hmsh_escalations (namespace, app_id, status, role, resolved_at, updated_at, created_at)
       VALUES ('hmsh', $1, $2, $3, ${status === 'resolved' ? ended : 'NULL'}, ${endedDaysAgo == null ? 'now()' : ended}, now() - interval '400 days')
       RETURNING id`,
      [extra.app ?? appId, status, extra.role ?? 'reviewer'],
    );
    return rows[0].id;
  };

  const waits = (references = true) =>
    references ? [{ table: `${schema}.test_waits`, column: 'escalation_id', openColumn: 'delivered_at' }] : [];

  const seedEscalationScenario = async () => {
    await seedEscalation(90, { role: 'reviewer' });
    await seedEscalation(95, { status: 'cancelled', role: 'packer' });
    await seedEscalation(100, { status: 'expired', role: 'reviewer' });
    await seedEscalation(null);
    await seedEscalation(10);
    const awaiting = await seedEscalation(90);
    const delivered = await seedEscalation(90);
    await client.query(`INSERT INTO ${schema}.test_waits VALUES ($1, NULL), ($2, now())`, [awaiting, delivered]);
    await seedEscalation(90, { app: OTHER_APP });
    return { awaiting };
  };

  const escalationCount = async (app = appId) =>
    Number((await client.query(`SELECT count(*) FROM public.hmsh_escalations WHERE app_id = $1`, [app])).rows[0].count);

  it('classifies escalations: ended rows eligible, pending, recent and awaiting delivery kept', async () => {
    await seedEscalationScenario();
    const survey = await DBA.surveyRetention({
      appId, client, criteria: [{ target: 'escalations', before, references: waits() }],
    });
    const esc = survey.targets[0];
    expect(esc.eligible).toBe(4);
    expect(esc.protected).toEqual({ pending: 1, newerThanCutoffEnded: 1, openReference: 1 });
    expect(esc.byRole).toEqual([{ entity: 'reviewer', count: 3 }, { entity: 'packer', count: 1 }]);
    expect(esc.tables[0].table).toBe('public.hmsh_escalations');
    // A regular (unpartitioned) table still reports its own storage.
    expect(esc.tables[0].totalBytes).toBeGreaterThan(0);
    expect(new Date(esc.newest!).getTime()).toBeLessThan(new Date(before).getTime());
  });

  it('walks ended escalations in batches and leaves every kept row and other apps alone', async () => {
    const { awaiting } = await seedEscalationScenario();
    const asOf = await asOfNow();
    let after: RetentionWatermark | null = null;
    let deleted = 0;
    let done = false;
    while (!done) {
      const batch = await DBA.deleteRetentionBatch({
        appId, client, limit: 1, after, criteria: { target: 'escalations', before, asOf, references: waits() },
      });
      deleted += batch.deleted;
      after = batch.watermark;
      done = batch.done;
    }
    expect(deleted).toBe(4);
    expect(await escalationCount()).toBe(3);
    expect(await escalationCount(OTHER_APP)).toBe(1);
    const kept = await client.query(`SELECT status FROM public.hmsh_escalations WHERE id = $1`, [awaiting]);
    expect(kept.rows[0].status).toBe('resolved');
  });

  it('keeps escalations younger than minimumAgeDays whatever before says', async () => {
    await seedEscalation(10);
    const asOf = await asOfNow();
    const run = (minimumAgeDays: number) => DBA.deleteRetentionBatch({
      appId, client, limit: 10, minimumAgeDays, criteria: { target: 'escalations', before: asOf, asOf },
    });
    expect((await run(90)).deleted).toBe(0);
    expect((await run(7)).deleted).toBe(1);
  });

  it('refuses an escalation reference with an unsafe SQL name', async () => {
    await expect(DBA.surveyRetention({
      appId, client,
      criteria: [{ target: 'escalations', before, references: [{ table: 'x; drop table y', column: 'id', openColumn: 'z' }] }],
    })).rejects.toThrow(/Invalid SQL name/);
  });

  it('rejects invalid input before touching rows', async () => {
    const asOf = await asOfNow();
    await expect(
      DBA.deleteRetentionBatch({ appId, client, limit: 0, criteria: { target: 'jobs', before, asOf } }),
    ).rejects.toThrow(/limit/);
    await expect(
      DBA.deleteRetentionBatch({
        appId, client, limit: 1, criteria: { target: 'nope' as any, before, asOf },
      }),
    ).rejects.toThrow(/Unknown retention target/);
    await expect(
      DBA.deleteRetentionBatch({ appId, client, limit: 1, criteria: { target: 'jobs', before } as any }),
    ).rejects.toThrow(/asOf/);
  });

  it('creates no functions and leaves the client outside a transaction', async () => {
    await seedOldJob('old-a');
    await DBA.surveyRetention({ appId, client, criteria: [{ target: 'jobs', before }] });
    await DBA.deleteRetentionBatch({
      appId, client, limit: 5, criteria: { target: 'jobs', before, asOf: await asOfNow() },
    });
    const functions = await client.query(
      `SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
       WHERE n.nspname = $1 AND p.proname = 'prune'`,
      [schema],
    );
    expect(Number(functions.rows[0].count)).toBe(0);
    const state = await client.query(`SELECT now() = statement_timestamp() AS outside`);
    expect(state.rows[0].outside).toBe(true);
  });
});
