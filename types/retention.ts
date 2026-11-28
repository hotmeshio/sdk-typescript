import { PostgresClientType } from './postgres';

/**
 * A table family that accumulates rows once work completes.
 *
 * - `jobs` — completed jobs and their `jobs_attributes` rows
 * - `engine_streams` — processed engine stream messages
 * - `worker_streams` — processed worker stream messages
 * - `escalations` — ended (`resolved`, `cancelled`, `expired`) rows of
 *   `public.hmsh_escalations` for the app
 */
export type RetentionTarget =
  | 'jobs'
  | 'engine_streams'
  | 'worker_streams'
  | 'escalations';

/**
 * A table outside the engine that holds escalation ids. An escalation is
 * kept while any row here names it with `openColumn` still null, such as an
 * outcome a relay has yet to deliver. Identifiers are plain SQL names.
 */
export interface RetentionEscalationReference {
  /** Schema-qualified table, e.g. `public.lt_durable_waits`. */
  table: string;
  /** Column holding the escalation id. */
  column: string;
  /** Column that is null while the reference is still open, e.g. `delivered_at`. */
  openColumn: string;
}

/**
 * Which rows of one target are in scope. Every bound is an absolute
 * timestamp, so a survey and the batches that follow it select the
 * same rows no matter when each one runs.
 */
export interface RetentionCriteria {
  target: RetentionTarget;

  /**
   * Rows completed (jobs), processed (streams) or ended (escalations)
   * strictly before this instant are in scope. ISO 8601 or a Postgres
   * timestamptz literal.
   */
  before: string;

  /**
   * The instant the scope was frozen. A job is in scope only when its
   * engine retention (`expired_at`) ended before this instant.
   * Defaults to the database clock when the call runs.
   */
  asOf?: string;

  /**
   * Streams only. Dead-lettered messages are kept unless this is true.
   * @default false
   */
  includeDeadLettered?: boolean;

  /** Escalations only. Keep escalations still named by an open reference. */
  references?: RetentionEscalationReference[];
}

/**
 * Position of the last row a batch visited. Batches walk each target
 * oldest first; passing the previous watermark continues the walk
 * without revisiting rows that were kept.
 */
export interface RetentionWatermark {
  /** `expired_at` of the last visited row, at full database precision. */
  at: string;
  /** Job id, or stream message id. */
  id: string;
  /** Stream name (streams only). */
  stream?: string;
}

/** Rows a survey found in scope but kept, by reason. */
export interface RetentionProtectedCounts {
  /** Jobs still running (`expired_at` not yet set). */
  open?: number;
  /** Completed jobs whose engine retention has not ended. */
  inRetention?: number;
  /** Jobs completed on or after `before`. */
  newerThanCutoff?: number;
  /** Jobs whose workflow has a pending escalation. */
  pendingEscalation?: number;
  /** Jobs whose root or parent workflow is still running. */
  openOrigin?: number;
  /** Streams: messages processed on or after `before`. */
  newerThanCutoffMessages?: number;
  /** Streams: dead-lettered messages kept by default. */
  deadLettered?: number;
  /** Streams: messages not yet processed. */
  unprocessed?: number;
  /** Escalations: rows still pending (never eligible). */
  pending?: number;
  /** Escalations: ended on or after `before`. */
  newerThanCutoffEnded?: number;
  /** Escalations: named by an open reference (see `references`). */
  openReference?: number;
}

export interface RetentionHistogramBucket {
  /** Start of the bucket (ISO 8601). */
  bucket: string;
  count: number;
}

export interface RetentionEntityCount {
  entity: string | null;
  count: number;
}

/** Storage statistics summed over a table's partitions. */
export interface RetentionTableStats {
  table: string;
  liveRows: number;
  deadRows: number;
  totalBytes: number;
  indexBytes: number;
  lastAutovacuum: string | null;
  lastAutoanalyze: string | null;
}

export interface RetentionAttributeEstimate {
  /** Attribute rows that would be deleted with the eligible jobs. */
  rows: number;
  /** True when counted; false when projected from a sample. */
  exact: boolean;
  /** Mean attribute rows per eligible job. */
  perJob: number;
  /** Jobs inspected to produce the figure. */
  sampled: number;
}

export interface RetentionTargetSurvey {
  target: RetentionTarget;
  before: string;
  asOf: string;
  includeDeadLettered: boolean;
  /** Rows that a batch walk would delete. */
  eligible: number;
  /** Completion (jobs) or processing (streams) time of the oldest eligible row. */
  oldest: string | null;
  /** Completion (jobs) or processing (streams) time of the newest eligible row. */
  newest: string | null;
  protected: RetentionProtectedCounts;
  histogram: RetentionHistogramBucket[];
  /** Jobs only: eligible jobs by entity, largest first. */
  byEntity?: RetentionEntityCount[];
  /** Escalations only: eligible rows by role, largest first (in `entity`). */
  byRole?: RetentionEntityCount[];
  /** Jobs only. */
  attributes?: RetentionAttributeEstimate;
  /** Projected bytes held by eligible rows (heap and indexes). */
  estimatedBytes: number;
  tables: RetentionTableStats[];
}

export interface RetentionReplicationSlot {
  name: string;
  plugin: string | null;
  active: boolean;
  /** Bytes of WAL the slot still holds; null when not readable. */
  lagBytes: number | null;
}

export interface RetentionLongTransaction {
  pid: number;
  seconds: number;
  state: string | null;
  query: string | null;
}

export interface RetentionHealth {
  serverVersion: string;
  /** Unprocessed stream messages (the engine backlog). */
  backlog: { engine: number; worker: number };
  replicationSlots: RetentionReplicationSlot[] | null;
  longTransactions: RetentionLongTransaction[] | null;
}

export interface RetentionSurvey {
  appId: string;
  schema: string;
  surveyedAt: string;
  targets: RetentionTargetSurvey[];
  health: RetentionHealth;
}

export interface SurveyRetentionOptions {
  appId: string;
  /** A connected client. The caller owns its lifetime. */
  client: PostgresClientType;
  criteria: RetentionCriteria[];
  /** Histogram bucket width. @default 'week' */
  bucket?: 'day' | 'week' | 'month';
  /**
   * Count attribute rows exactly at or below this many eligible jobs;
   * project from a sample above it. @default 5000
   */
  exactAttributeJobs?: number;
  /** Jobs sampled for the attribute projection. @default 500 */
  attributeSampleJobs?: number;
  /** Per-statement timeout for survey queries. @default 120000 */
  statementTimeoutMs?: number;
}

export interface DeleteRetentionBatchOptions {
  appId: string;
  /** A connected client, not inside a transaction. The caller owns its lifetime. */
  client: PostgresClientType;
  /** `asOf` is required so every batch of a walk shares one frozen scope. */
  criteria: RetentionCriteria & { asOf: string };
  /** Continue after this row. Omit to start from the oldest. */
  after?: RetentionWatermark | null;
  /** Maximum jobs (with their attributes) or stream messages to delete. */
  limit: number;
  /**
   * Rows completed (jobs) or processed (streams) within this many days of
   * the database clock are never deleted, whatever `before` says. A second
   * guard inside the query, so a caller bug cannot reach younger rows.
   * @default 0
   */
  minimumAgeDays?: number;
  /** @default 2000 */
  lockTimeoutMs?: number;
  /** @default 30000 */
  statementTimeoutMs?: number;
  /**
   * Run the batch and roll it back. Measures cost without deleting.
   * @default false
   */
  rehearse?: boolean;
}

export interface RetentionBatchResult {
  target: RetentionTarget;
  /** Jobs or stream messages deleted (or that would be, when rehearsed). */
  deleted: number;
  /** Jobs only: attribute rows deleted with them. */
  attributesDeleted: number;
  /** Last visited row; pass as `after` to continue. */
  watermark: RetentionWatermark | null;
  /** True when fewer than `limit` rows remained in scope. */
  done: boolean;
  rehearsed: boolean;
  /** Wall time of the transaction in milliseconds. */
  ms: number;
}

export interface ReadRetentionPressureOptions {
  appId: string;
  client: PostgresClientType;
  /** Count sessions waiting on locks held by this backend pid. */
  blockerPid?: number;
}

/** Signals a caller checks between batches to decide whether to slow down. */
export interface RetentionPressure {
  backlog: { engine: number; worker: number };
  /** Largest WAL lag across replication slots; null when not readable. */
  maxReplicationLagBytes: number | null;
  /** Sessions waiting on `blockerPid`; 0 when not requested. */
  blockedSessions: number;
  /** Dead rows summed per target table. */
  deadRows: Record<RetentionTarget, number>;
  readAt: string;
}

/** A HotMesh app schema that holds jobs and stream tables. */
export interface RetentionApp {
  schema: string;
  tables: RetentionTarget[];
}

export interface ReadRetentionOverviewOptions {
  appId: string;
  client: PostgresClientType;
}

/** A cheap, index-only look at one target. */
export interface RetentionTargetOverview {
  target: RetentionTarget;
  /**
   * Jobs: completion time of the finished job whose engine retention ends
   * first. Streams: processing time of the oldest processed message.
   * Null when the table holds none.
   */
  oldest: string | null;
  tables: RetentionTableStats[];
}

/** Sizes and oldest ages for every target, read from indexes and statistics. */
export interface RetentionOverview {
  appId: string;
  schema: string;
  readAt: string;
  targets: RetentionTargetOverview[];
  backlog: { engine: number; worker: number };
}
