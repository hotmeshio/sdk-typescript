import {
  ReadRetentionPressureOptions,
  RetentionApp,
  RetentionPressure,
  RetentionTarget,
} from '../../../types/retention';
import { PostgresClientType } from '../../../types/postgres';

import {
  RETENTION_TARGETS,
  SCHEMA_TARGETS,
  backlogSQL,
  discoverAppsSQL,
  iso,
  tablesFor,
} from './sql';
import {
  hasEscalationsTable,
  readReplicationSlots,
  readTablesStats,
  toNumber,
} from './session';

/**
 * Signals to check between batches: engine backlog, replication lag,
 * sessions waiting on the deleting backend, and dead rows per target.
 */
export async function readRetentionPressure(
  schema: string,
  options: ReadRetentionPressureOptions,
): Promise<RetentionPressure> {
  const { client, blockerPid } = options;

  const clock = await client.query(`SELECT ${iso('now()')} AS now`);
  const backlog = await client.query(backlogSQL(schema));
  const slots = await readReplicationSlots(client);
  const blocked = blockerPid
    ? await client.query(
        `SELECT count(*)::int AS waiting FROM pg_stat_activity
         WHERE $1::int = ANY (pg_blocking_pids(pid))`,
        [blockerPid],
      )
    : { rows: [{ waiting: 0 }] };

  const hasEscalations = await hasEscalationsTable(client);
  const deadRows = {} as Record<RetentionTarget, number>;
  for (const target of RETENTION_TARGETS) {
    if (target === 'escalations' && !hasEscalations) {
      deadRows[target] = 0;
      continue;
    }
    const stats = await readTablesStats(client, tablesFor(schema, target));
    deadRows[target] = stats.reduce((sum, s) => sum + s.deadRows, 0);
  }

  const lags = (slots ?? [])
    .map((slot) => slot.lagBytes)
    .filter((lag): lag is number => lag != null);

  return {
    backlog: {
      engine: toNumber(backlog.rows[0].engine),
      worker: toNumber(backlog.rows[0].worker),
    },
    maxReplicationLagBytes:
      slots == null ? null : lags.length ? Math.max(...lags) : 0,
    blockedSessions: toNumber(blocked.rows[0].waiting),
    deadRows,
    readAt: clock.rows[0].now,
  };
}

/** HotMesh app schemas that hold retention tables. */
export async function discoverRetentionApps(
  client: PostgresClientType,
): Promise<RetentionApp[]> {
  const { rows } = await client.query(discoverAppsSQL, [SCHEMA_TARGETS]);
  const escalations = await hasEscalationsTable(client);
  return rows
    .map((row: any) => {
      const tables = (row.tables as string[]).filter(
        (t): t is RetentionTarget =>
          SCHEMA_TARGETS.includes(t as RetentionTarget),
      );
      // The shared escalations table serves every app that has jobs.
      if (escalations && tables.includes('jobs')) tables.push('escalations');
      return { schema: row.schema as string, tables };
    })
    .filter((app) => app.tables.length > 0);
}
