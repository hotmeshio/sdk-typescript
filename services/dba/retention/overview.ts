import {
  ReadRetentionOverviewOptions,
  RetentionOverview,
  RetentionTargetOverview,
} from '../../../types/retention';

import {
  ENDED_AT,
  ESCALATIONS_TABLE,
  RETENTION_TARGETS,
  backlogSQL,
  iso,
  tablesFor,
} from './sql';
import { hasEscalationsTable, readTablesStats, toNumber } from './session';

/** The oldest settled row of a target, read from the index that orders it. */
function oldestSQL(schema: string, target: string): string {
  if (target === 'jobs') {
    return `SELECT ${iso('updated_at')} AS oldest FROM ${schema}.jobs
            WHERE expired_at IS NOT NULL ORDER BY expired_at LIMIT 1`;
  }
  if (target === 'escalations') {
    return `SELECT ${iso(ENDED_AT)} AS oldest FROM ${ESCALATIONS_TABLE} e
            WHERE e.app_id = $1 AND e.status <> 'pending'
              AND e.status IN ('resolved', 'cancelled', 'expired')
            ORDER BY ${ENDED_AT} LIMIT 1`;
  }
  return `SELECT ${iso('expired_at')} AS oldest FROM ${schema}.${target}
          WHERE expired_at IS NOT NULL ORDER BY expired_at LIMIT 1`;
}

/**
 * Sizes, dead rows and the oldest settled row per target. Every read is
 * an index probe or a statistics lookup, so it is safe to call often.
 */
export async function readRetentionOverview(
  schema: string,
  options: ReadRetentionOverviewOptions,
): Promise<RetentionOverview> {
  const { client } = options;
  const clock = await client.query(`SELECT ${iso('now()')} AS now`);

  const hasEscalations = await hasEscalationsTable(client);
  const targets: RetentionTargetOverview[] = [];
  for (const target of RETENTION_TARGETS) {
    if (target === 'escalations' && !hasEscalations) continue;
    const oldest = await client.query(
      oldestSQL(schema, target),
      target === 'escalations' ? [options.appId] : [],
    );
    targets.push({
      target,
      oldest: oldest.rows[0]?.oldest ?? null,
      tables: await readTablesStats(client, tablesFor(schema, target)),
    });
  }

  const backlog = await client.query(backlogSQL(schema));
  return {
    appId: options.appId,
    schema,
    readAt: clock.rows[0].now,
    targets,
    backlog: {
      engine: toNumber(backlog.rows[0].engine),
      worker: toNumber(backlog.rows[0].worker),
    },
  };
}
