import {
  RetentionReplicationSlot,
  RetentionTableStats,
  RetentionTarget,
} from '../../../types/retention';
import { PostgresClientType } from '../../../types/postgres';

import { RETENTION_TARGETS, replicationSlotsSQL, tableStatsSQL } from './sql';

interface TransactionSettings {
  readOnly?: boolean;
  lockTimeoutMs?: number;
  statementTimeoutMs?: number;
  /** Roll back instead of committing (rehearsals). */
  rollback?: boolean;
}

export function assertTarget(
  target: string,
): asserts target is RetentionTarget {
  if (!RETENTION_TARGETS.includes(target as RetentionTarget)) {
    throw new Error(
      `Unknown retention target "${target}"; expected one of ${RETENTION_TARGETS.join(', ')}`,
    );
  }
}

export function assertPositiveInt(
  name: string,
  value: number,
  max: number,
): void {
  if (!Number.isInteger(value) || value < 1 || value > max) {
    throw new Error(
      `${name} must be an integer from 1 to ${max}; received ${value}`,
    );
  }
}

export const toNumber = (value: unknown): number =>
  value == null ? 0 : Number(value);

/**
 * Runs `work` inside one transaction on the caller's client with
 * transaction-scoped timeouts. Rolls back on error, or always when
 * `rollback` is set.
 */
export async function withTransaction<T>(
  client: PostgresClientType,
  settings: TransactionSettings,
  work: () => Promise<T>,
): Promise<T> {
  await client.query(
    settings.readOnly
      ? 'BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY'
      : 'BEGIN',
  );
  try {
    if (settings.lockTimeoutMs != null) {
      await client.query(
        `SET LOCAL lock_timeout = ${Math.trunc(settings.lockTimeoutMs)}`,
      );
    }
    if (settings.statementTimeoutMs != null) {
      await client.query(
        `SET LOCAL statement_timeout = ${Math.trunc(settings.statementTimeoutMs)}`,
      );
    }
    const result = await work();
    await client.query(settings.rollback ? 'ROLLBACK' : 'COMMIT');
    return result;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  }
}

export async function hasEscalationsTable(
  client: PostgresClientType,
): Promise<boolean> {
  const { rows } = await client.query(
    `SELECT to_regclass('public.hmsh_escalations') IS NOT NULL AS present`,
  );
  return rows[0]?.present === true;
}

export async function readTableStats(
  client: PostgresClientType,
  table: string,
): Promise<RetentionTableStats> {
  const { rows } = await client.query(tableStatsSQL, [table]);
  const row = rows[0] ?? {};
  return {
    table,
    liveRows: toNumber(row.live_rows),
    deadRows: toNumber(row.dead_rows),
    totalBytes: toNumber(row.total_bytes),
    indexBytes: toNumber(row.index_bytes),
    lastAutovacuum: row.last_autovacuum ?? null,
    lastAutoanalyze: row.last_autoanalyze ?? null,
  };
}

/** Statistics for several tables, read one after another on the client. */
export async function readTablesStats(
  client: PostgresClientType,
  tables: string[],
): Promise<RetentionTableStats[]> {
  const stats: RetentionTableStats[] = [];
  for (const table of tables) stats.push(await readTableStats(client, table));
  return stats;
}

/** Slots and their WAL lag, or null when the role cannot read them. */
export async function readReplicationSlots(
  client: PostgresClientType,
): Promise<RetentionReplicationSlot[] | null> {
  try {
    const { rows } = await client.query(replicationSlotsSQL);
    return rows.map((row: any) => ({
      name: row.slot_name,
      plugin: row.plugin ?? null,
      active: row.active === true,
      lagBytes: row.lag_bytes == null ? null : Number(row.lag_bytes),
    }));
  } catch {
    return null;
  }
}
