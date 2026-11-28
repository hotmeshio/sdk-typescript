import { HMSH_LOGLEVEL } from '../../modules/enums';
import { formatISODate, guid, hashOptions } from '../../modules/utils';
import { HotMesh } from '../hotmesh';
import {
  EventsConfig,
  SystemEvent,
  EscalationVerb,
} from '../../types/system_events';
import { Connection } from '../../types/durable';
import { StreamStatus } from '../../types';
import { StreamDataType } from '../../types/stream';
import {
  EscalationWakeCommand,
  EscalationEntry,
  ClaimEscalationResult,
  ClaimByMetadataResult,
  ReleaseEscalationResult,
  ResolveEscalationResult,
  CancelEscalationResult,
  ListEscalationsParams,
  StatsEscalationsParams,
  EscalationStats,
  CreateEscalationParams,
  UpdateEscalationParams,
  AppendMilestonesParams,
  ClaimEscalationParams,
  ClaimByMetadataParams,
  ReleaseEscalationParams,
  ResolveEscalationParams,
  ResolveByMetadataParams,
  EscalateToRoleParams,
  MigrateEscalationParams,
  ClaimManyParams,
  EscalateManyToRoleParams,
  UpdateManyPriorityParams,
  ResolveManyParams,
  ResolveAllOrNoneParams,
  ResolveAllOrNoneResult,
  PruneEscalationsParams,
  PruneEscalationsResult,
  ResolvedByIdentity,
  ClaimManyByQueryParams,
  ResolveBatchItemParams,
  ResolveBatchItemByMetadataParams,
  ResolveBatchItemResult,
  AccumulateItemParams,
  AccumulateItemByMetadataParams,
  AccumulateItemResult,
  AccumulateReciprocalSelector,
  RemoveAccumulatedItemParams,
  RemoveAccumulatedItemByMetadataParams,
  RemoveAccumulatedItemResult,
  FlagBatchItemParams,
  FlagBatchItemResult,
  UnflagBatchItemParams,
  UnflagBatchItemResult,
  ESCALATION_BATCH_WAKE_ON_FLAG_KEY,
} from '../../types/hmsh_escalations';
import { APP_ID } from '../durable/schemas/factory';

import {
  ACCUMULATE_RESERVED_METADATA_KEYS,
  assertAccumulateItemKey,
} from './accumulate';
import { assertBatchFlagParams } from './batch';

/**
 * Reserved signal-payload key carrying resolution provenance
 * (`EscalationResolution`) to the waiting workflow. The `$` prefix marks the
 * control-key namespace — consumer payload fields never collide with it.
 */
export const ESCALATION_RESOLUTION_KEY = '$resolution';

export type GetHotMeshFn = (
  topic: string | null,
  namespace?: string,
) => Promise<HotMesh>;

export interface EscalationClientConfig {
  /** Postgres connection options — used when creating a standalone EscalationClient. */
  connection?: Connection;
  /**
   * Inject a pre-existing `getHotMeshClient` function (e.g. from Durable.Client).
   * When provided, the client reuses the caller's engine pool — no extra connections.
   */
  getHotMeshClient?: GetHotMeshFn;
  /**
   * Optional system-event sink. When set, this client calls `events.publish`
   * post-commit for every escalation lifecycle transition it performs.
   * Fire-and-forget; a publish error never fails the committed operation.
   */
  events?: EventsConfig;
}

/**
 * Standalone client for the `public.hmsh_escalations` signal-pause surface.
 *
 * Requires NO dependency on `services/durable/`. Any HotMesh consumer — AI
 * agent, YAML DAG worker, REST API — can interact with the escalation queue
 * directly with just a Postgres connection.
 *
 * Signal delivery (for `resolve()` / `resolveByMetadata()`) uses HotMesh's
 * `engine.signal()` internally. The engine is initialised lazily on first use
 * and cached for the lifetime of the process.
 *
 * @example
 * ```typescript
 * import { Escalations } from '@hotmeshio/hotmesh';
 * import { Client as Postgres } from 'pg';
 *
 * const client = new Escalations.Client({
 *   connection: {
 *     class: Postgres,
 *     options: { connectionString: 'postgresql://usr:pwd@localhost:5432/db' },
 *   },
 * });
 *
 * // Claim the next available approval for the 'manager' role
 * const result = await client.claimByMetadata({
 *   key: 'orderId', value: 'order-123',
 *   assignee: 'alice@company.com',
 *   roles: ['manager'],
 * });
 *
 * if (result.ok) {
 *   await client.resolve({ id: result.entry.id, resolverPayload: { approved: true } });
 * }
 * ```
 */
export class EscalationClientService {
  private readonly _engine: GetHotMeshFn;
  private readonly _events?: EventsConfig;

  static instances = new Map<string, HotMesh | Promise<HotMesh>>();

  constructor(config: EscalationClientConfig = {}) {
    if (config.getHotMeshClient) {
      this._engine = config.getHotMeshClient;
    } else if (config.connection) {
      this._engine = this._makeEngineFactory(config.connection);
    } else {
      throw new Error(
        'EscalationClient requires either `connection` or `getHotMeshClient`',
      );
    }
    this._events = config.events;
  }

  /**
   * Fires the configured `events.publish` hook post-commit.
   * Detached (not awaited); a publish error never fails the caller.
   * @private
   */
  private _emit(
    verb: EscalationVerb,
    entry: EscalationEntry,
    assignedAtCreation?: boolean,
  ): void {
    if (!this._events?.publish) return;
    const ts = new Date().toISOString();
    const updatedAt = entry.updated_at ? formatISODate(entry.updated_at) : ts;
    const event: SystemEvent = {
      event_id: `${entry.id}:${verb}:${updatedAt}`,
      type: `system.escalation.${entry.id}.${verb}`,
      ts,
      namespace: entry.namespace ?? '',
      app_id: entry.app_id ?? '',
      workflow_id: entry.workflow_id ?? undefined,
      topic: entry.topic ?? undefined,
      origin_id: entry.origin_id ?? undefined,
      parent_id: entry.parent_id ?? undefined,
      trace_id: entry.trace_id ?? undefined,
      span_id: entry.span_id ?? undefined,
      ...(assignedAtCreation !== undefined
        ? { assigned_at_creation: assignedAtCreation }
        : {}),
      data: entry as unknown as Record<string, unknown>,
    };
    void Promise.resolve(this._events.publish(event)).catch(() => {
      /* best-effort */
    });
  }

  /**
   * Fires per-row events for bulk operations. Skipped rows are not emitted.
   * @private
   */
  private _emitMany(
    verb: EscalationVerb,
    entries: EscalationEntry[],
    assignedAtCreation?: boolean,
  ): void {
    for (const entry of entries) this._emit(verb, entry, assignedAtCreation);
  }

  private _makeEngineFactory(connection: Connection): GetHotMeshFn {
    return async (
      topic: string | null,
      namespace?: string,
    ): Promise<HotMesh> => {
      const optionsHash = this._hashConnection(connection);
      const targetNS = namespace ?? APP_ID;
      const key = `esc:${optionsHash}.${targetNS}`;
      if (EscalationClientService.instances.has(key)) {
        return await EscalationClientService.instances.get(key)!;
      }
      const pending = HotMesh.init({
        appId: targetNS,
        taskQueue: topic ?? undefined,
        logLevel: HMSH_LOGLEVEL,
        engine: { connection },
      });
      EscalationClientService.instances.set(key, pending);
      return await pending;
    };
  }

  private _hashConnection(connection: Connection): string {
    if ('options' in connection) {
      return hashOptions(connection.options);
    }
    const parts: string[] = [];
    for (const p in connection) {
      if ((connection as any)[p]?.options) {
        parts.push(hashOptions((connection as any)[p].options));
      }
    }
    return parts.join('');
  }

  // ─── Signal delivery ───────────────────────────────────────────────────────

  /**
   * Composes the signal `data` delivered to the waiting workflow. When the
   * resolving caller supplies `resolvedBy`, resolution provenance (escalation
   * id + resolver identity) rides under the reserved `$resolution` key —
   * making the waiter's payload contract deterministic per call site. Without
   * `resolvedBy` the payload passes through byte-identical, so callers that
   * exact-match on payloads are unaffected. The enrichment rides the SIGNAL
   * only — the stored `resolver_payload` column receives the caller's payload
   * untouched.
   */
  private _signalData(
    payload: Record<string, unknown> | undefined,
    escalationId: string,
    resolvedBy?: ResolvedByIdentity,
  ): Record<string, unknown> {
    if (!resolvedBy) return payload ?? {};
    return {
      ...(payload ?? {}),
      [ESCALATION_RESOLUTION_KEY]: {
        escalationId,
        resolvedBy: resolvedBy.id,
        ...(resolvedBy.email ? { resolvedByEmail: resolvedBy.email } : {}),
      },
    };
  }

  private async _deliverEscalationSignal(
    ns: string,
    topic: string | null | undefined,
    signalPayload: { id: string; data: Record<string, unknown> },
  ): Promise<boolean> {
    if (topic) {
      try {
        const tc = await this._engine(topic, ns);
        await tc.engine.signal(topic, signalPayload, StreamStatus.SUCCESS, 200);
        return true;
      } catch {
        /* topic not currently registered — fall through */
      }
    }
    let delivered = false;
    try {
      const sc = await this._engine(`${ns}.wfs.signal`, ns);
      await sc.engine.signal(
        `${ns}.wfs.signal`,
        signalPayload,
        StreamStatus.SUCCESS,
        200,
      );
      delivered = true;
    } catch {}
    try {
      const wc = await this._engine(`${ns}.wfs.wait`, ns);
      await wc.engine.signal(
        `${ns}.wfs.wait`,
        signalPayload,
        StreamStatus.SUCCESS,
        200,
      );
      delivered = true;
    } catch {}
    return delivered;
  }

  /**
   * Builds the wake as a webhook message so the store can commit it
   * INSIDE the resolve/cancel transaction — the wake becomes durable
   * with the status change, closing the crash window between commit and
   * post-commit signal delivery. Mirrors `_deliverEscalationSignal`'s
   * topic fallback chain; returns null when no hook rule is deployed
   * for any candidate topic (the caller then keeps post-commit
   * delivery as the only path, preserving prior behavior).
   */
  private async _buildWakeCommand(
    ns: string,
    topic: string | null | undefined,
    signalKey: string,
    data: Record<string, unknown>,
  ): Promise<EscalationWakeCommand | null> {
    const hm = await this._engine(null, ns);
    const engine = hm.engine as any;
    const candidates = [topic, `${ns}.wfs.signal`, `${ns}.wfs.wait`].filter(
      Boolean,
    ) as string[];
    for (const candidate of candidates) {
      try {
        const hookRule = await engine.taskService.getHookRule(candidate);
        if (!hookRule) continue;
        const [aid] = await engine.getSchema(`.${hookRule.to}`);
        const streamData = {
          type: StreamDataType.WEBHOOK,
          status: StreamStatus.SUCCESS,
          code: 200,
          metadata: { guid: guid(), aid, topic: candidate },
          data: { id: signalKey, data },
        };
        return {
          forSignalKey: signalKey,
          message: JSON.stringify(streamData),
        };
      } catch {
        /* candidate not deployed — try the next topic */
      }
    }
    return null;
  }

  // ─── Public API ─────────────────────────────────────────────────────────────

  /**
   * Returns all escalation rows matching the given filters. Each row includes
   * a computed `available` field (true = claimable). Supports `sortBy`,
   * `sortOrder`, `orderBy[]`, and multi-role `roles[]` filter.
   */
  async list(params?: ListEscalationsParams): Promise<EscalationEntry[]> {
    const hm = await this._engine(null, params?.namespace);
    return (hm.engine.store as any).listEscalations(params ?? {});
  }

  /**
   * Returns the count of escalation rows matching the given filters.
   * Uses the same filter parameters as `list()`.
   */
  async count(params?: ListEscalationsParams): Promise<number> {
    const hm = await this._engine(null, params?.namespace);
    return (hm.engine.store as any).countEscalations(params ?? {});
  }

  /**
   * @deprecated Use `DBA.deleteRetentionBatch({ criteria: { target: 'escalations', ... } })`,
   * which walks ended rows oldest first by end time, honors a minimum age,
   * and keeps escalations named by open references such as undelivered relay outcomes.
   *
   * Retention: deletes terminal escalation rows (`resolved`/`cancelled`/`expired`)
   * whose `updated_at` is older than the horizon (a Postgres interval string,
   * e.g. `'90 days'`). Terminal rows are inert — every engine state transition
   * guards on `status = 'pending'` — so pruning them is safe for live waiters,
   * claims, and signal delivery; this call is the engine-blessed way to age
   * out the audit backlog. Each call deletes at most `limit` rows (default
   * 10,000) in one atomic statement; loop until `deleted` is 0 to drain a
   * large backlog. `list()`/`get()`/`stats()` reads over windows older than
   * the pruning horizon reflect only the rows retained.
   */
  async prune(params: PruneEscalationsParams): Promise<PruneEscalationsResult> {
    const hm = await this._engine(null, params.namespace);
    return (hm.engine.store as any).pruneEscalations(params);
  }

  /** Returns a single escalation row by UUID. Returns `null` if not found. */
  async get(id: string, namespace?: string): Promise<EscalationEntry | null> {
    const hm = await this._engine(null, namespace);
    return (hm.engine.store as any).getEscalation(id, namespace);
  }

  /** Looks up an escalation by `signal_key` — the value passed to `condition()`. */
  async getBySignalKey(
    signalKey: string,
    namespace?: string,
  ): Promise<EscalationEntry | null> {
    const hm = await this._engine(null, namespace);
    return (hm.engine.store as any).getEscalationBySignalKey(
      signalKey,
      namespace,
    );
  }

  /**
   * Creates a standalone escalation row with `signal_key = null`.
   * Useful for external task tracking that doesn't need to resume a workflow.
   */
  async create(params: CreateEscalationParams): Promise<EscalationEntry> {
    const hm = await this._engine(null, params.namespace);
    const entry = await (hm.engine.store as any).createEscalation(params);
    if (entry) {
      this._emit('created', entry);
      // A born-assigned row is created AND claimed in one commit — state
      // both, in that order, so hand-off consumers act without inferring.
      if (entry.assigned_to != null) this._emit('claimed', entry, true);
    }
    return entry;
  }

  /**
   * Patches an existing escalation row. `metadata` is merged, not replaced.
   * Signal routing fields can be enriched after creation.
   */
  async update(
    params: UpdateEscalationParams,
  ): Promise<EscalationEntry | null> {
    const hm = await this._engine(null, params.namespace);
    return (hm.engine.store as any).updateEscalation(params);
  }

  /** Appends milestone entries to the escalation's audit trail. */
  async appendMilestones(
    params: AppendMilestonesParams,
  ): Promise<EscalationEntry | null> {
    const hm = await this._engine(null, params.namespace);
    return (hm.engine.store as any).appendEscalationMilestones(params);
  }

  /**
   * Atomically claims an escalation by UUID. Implicit model: `status` stays
   * `'pending'`; claim is expressed via `assigned_to` + `assigned_until`.
   * Returns `isExtension: true` when the same assignee re-claims a row they already hold.
   */
  async claim(params: ClaimEscalationParams): Promise<ClaimEscalationResult> {
    const hm = await this._engine(null, params.namespace);
    const result = await (hm.engine.store as any).claimEscalation(params);
    if (result.ok === true) this._emit('claimed', result.entry, false);
    return result;
  }

  /**
   * Atomically claims the highest-priority pending escalation whose `metadata`
   * contains the given key/value. Optionally merges `metadata` into the claimed row
   * in the same atomic UPDATE. Returns `isExtension: true` when the same assignee
   * re-claims a row they already hold (extends the expiry).
   */
  async claimByMetadata(
    params: ClaimByMetadataParams,
  ): Promise<ClaimByMetadataResult> {
    const hm = await this._engine(null, params.namespace);
    const result = await (hm.engine.store as any).claimEscalationByMetadata(
      params,
    );
    if (result.ok === true) this._emit('claimed', result.entry, false);
    return result;
  }

  /** Releases a claimed escalation, returning it to available status. */
  async release(
    params: ReleaseEscalationParams,
  ): Promise<ReleaseEscalationResult> {
    const hm = await this._engine(null, params.namespace);
    const result = await (hm.engine.store as any).releaseEscalation(params);
    if (result.ok === true) this._emit('released', result.entry);
    return result;
  }

  /**
   * Reassigns the escalation to a different role, clearing any current claim
   * and resetting status to `'pending'`.
   */
  async escalateToRole(
    params: EscalateToRoleParams,
  ): Promise<EscalationEntry | null> {
    const hm = await this._engine(null, params.namespace);
    const entry = await (hm.engine.store as any).escalateEscalationToRole(
      params,
    );
    if (entry) this._emit('reassigned', entry);
    return entry;
  }

  /**
   * Cancels a pending escalation and delivers a cancellation signal to the
   * waiting workflow so that `condition()` returns `null`. Terminal rows
   * return `already-terminal`. The cancellation wake commits inside the
   * cancel transaction (same durability contract as `resolve()`); when no
   * hook rule is deployed for any candidate topic, delivery falls back to
   * a best-effort post-commit publish.
   */
  async cancel(
    id: string,
    namespace?: string,
  ): Promise<CancelEscalationResult> {
    const ns = namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //pre-build the cancellation wake so it commits INSIDE the cancel
    //transaction — condition() resumes with null even if the process
    //dies the instant the cancel commits
    let wakeCommand: EscalationWakeCommand | null = null;
    const preview = await store.getEscalation(id, namespace);
    if (preview?.signal_key) {
      wakeCommand = await this._buildWakeCommand(
        ns,
        preview.topic,
        preview.signal_key,
        { __escalation_cancelled: true },
      );
    }

    const result = await store.cancelEscalation(
      id,
      namespace,
      wakeCommand ?? undefined,
    );
    if (result.ok === true) {
      this._emit('cancelled', result.entry);
      if (result.entry.signal_key && !result.wakeEnqueued) {
        await this._deliverEscalationSignal(ns, result.entry.topic, {
          id: result.entry.signal_key,
          data: { __escalation_cancelled: true },
        });
      }
    }
    return result;
  }

  /**
   * Emits local `cancelled` events for a batch of already-cancelled escalation
   * entries. Called by `WorkflowHandleService.terminate()` after the single
   * atomic transaction that interrupts the workflow and cancels its escalations
   * has committed. Fire-and-forget via the configured `events.publish` sink
   * (e.g. NATS) — instance-local, never broadcast via Postgres LISTEN/NOTIFY.
   */
  emitCancelledBatch(entries: EscalationEntry[]): void {
    this._emitMany('cancelled', entries);
  }

  /**
   * Resolves a pending escalation by UUID. Uses an explicit Postgres transaction
   * with FOR UPDATE + WHERE guard: only one concurrent caller can commit the
   * status change; the committed resolved row with its `signal_key` is the
   * durable proof. Signal delivery is best-effort post-commit — the resolved
   * row is the recovery record for any missed delivery. Returns the updated
   * row as `entry` on success.
   *
   * Pass `params.metadata` to merge the resolution outcome ("what actually
   * happened") into the row's GIN-indexed `metadata` in the same atomic UPDATE,
   * making it `@>`-queryable alongside the creation metadata ("what was
   * intended"). This is distinct from `resolverPayload`, which is delivered to
   * the waiting workflow as `condition()`'s return value and is not GIN-indexed.
   *
   * Pass `params.assertClaim` to additionally require — inside the same guarded
   * UPDATE — that no active claim lock stands against that assignee. Blocks
   * with `claim-expired` (own claim window lapsed) or `claimed-by-other` (a
   * live window held by someone else); unclaimed rows and durable
   * pre-assignments (no window) resolve normally.
   */
  async resolve(
    params: ResolveEscalationParams,
    namespace?: string,
  ): Promise<ResolveEscalationResult> {
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //pre-build the wake so it commits INSIDE the resolve transaction; the
    //row's signal routing (signal_key, topic) is immutable after creation
    let wakeCommand: EscalationWakeCommand | null = null;
    const preview = await store.getEscalation(params.id, params.namespace);
    if (preview?.signal_key) {
      wakeCommand = await this._buildWakeCommand(
        ns,
        preview.topic,
        preview.signal_key,
        this._signalData(params.resolverPayload, params.id, params.resolvedBy),
      );
    }

    const dbResult = await store.resolveEscalation(
      {
        id: params.id,
        resolverPayload: params.resolverPayload,
        metadata: params.metadata,
        assertClaim: params.assertClaim,
      },
      wakeCommand ?? undefined,
      this._batchResolutionJson(params.id, params.resolvedBy),
    );
    if (!dbResult.ok) return dbResult;
    if (dbResult.signalKey && !dbResult.wakeEnqueued) {
      //the wake was not part of the commit (no hook rule found, or the
      //enqueue was rolled back to its savepoint) — deliver post-commit from
      //the committed payload (an accumulator row stores its collection)
      await this._deliverEscalationSignal(ns, dbResult.topic, {
        id: dbResult.signalKey,
        data: this._signalData(
          dbResult.entry.resolver_payload ?? {},
          params.id,
          params.resolvedBy,
        ),
      });
    }
    this._emit('resolved', dbResult.entry);
    return { ok: true, entry: dbResult.entry };
  }

  /**
   * Resolves the highest-priority matching escalation by metadata filter,
   * then delivers its signal. Same transaction + WHERE guard semantics as `resolve()`.
   *
   * The `key`/`value` are the *selector* used to find the row; pass
   * `params.metadata` to additionally merge a resolution patch into that row's
   * GIN-indexed `metadata` in the same atomic UPDATE. See {@link resolve}.
   */
  async resolveByMetadata(
    params: ResolveByMetadataParams,
    namespace?: string,
  ): Promise<ResolveEscalationResult> {
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //peek the row the resolve is expected to lock and pre-build its wake;
    //the forSignalKey guard covers the race where a different row wins
    let wakeCommand: EscalationWakeCommand | null = null;
    const preview = await store.peekEscalationByMetadata({
      key: params.key,
      value: params.value,
      roles: params.roles,
      namespace: params.namespace,
    });
    if (preview?.signalKey) {
      //the wake embeds the previewed row's id; forSignalKey pins it to that
      //row, so a different row winning the race falls through to post-commit
      //delivery where the winner's own id is used
      wakeCommand = await this._buildWakeCommand(
        ns,
        preview.topic,
        preview.signalKey,
        this._signalData(params.resolverPayload, preview.id, params.resolvedBy),
      );
    }

    const dbResult = await store.resolveEscalationByMetadata(
      {
        key: params.key,
        value: params.value,
        resolverPayload: params.resolverPayload,
        roles: params.roles,
        metadata: params.metadata,
      },
      wakeCommand ?? undefined,
      preview ? this._batchResolutionJson(preview.id, params.resolvedBy) : null,
    );
    if (!dbResult.ok) return dbResult;
    if (dbResult.signalKey && !dbResult.wakeEnqueued) {
      await this._deliverEscalationSignal(ns, dbResult.topic, {
        id: dbResult.signalKey,
        data: this._signalData(
          dbResult.entry.resolver_payload ?? {},
          dbResult.entry.id,
          params.resolvedBy,
        ),
      });
    }
    this._emit('resolved', dbResult.entry);
    return { ok: true, entry: dbResult.entry };
  }

  /**
   * Pre-serializes the `$resolution` control object merged into a completing
   * batch item's delivered collection. Rides the signal only — the stored
   * `resolver_payload` receives the bare collection.
   */
  private _batchResolutionJson(
    escalationId: string,
    resolvedBy?: ResolvedByIdentity,
  ): string | null {
    if (!resolvedBy) return null;
    return JSON.stringify({
      [ESCALATION_RESOLUTION_KEY]: {
        escalationId,
        resolvedBy: resolvedBy.id,
        ...(resolvedBy.email ? { resolvedByEmail: resolvedBy.email } : {}),
      },
    });
  }

  /**
   * Shared post-statement handling for both batch-item forms: post-commit
   * wake fallback (the committed `resolver_payload` — the full assembled
   * collection — is the recovery record) and lifecycle events
   * (`batch-item` on interim fills, `resolved` on completion and on a
   * `wakeOnFill` wake).
   */
  private async _settleBatchItemResult(
    ns: string,
    dbResult: ResolveBatchItemResult & {
      signalKey?: string | null;
      topic?: string | null;
      wakeEnqueued?: boolean;
    },
    resolvedBy?: ResolvedByIdentity,
  ): Promise<ResolveBatchItemResult> {
    if (!dbResult.ok) return dbResult;
    if (dbResult.outcome === 'completed' || dbResult.outcome === 'woke') {
      if (dbResult.signalKey && !dbResult.wakeEnqueued) {
        await this._deliverEscalationSignal(ns, dbResult.topic, {
          id: dbResult.signalKey,
          data: this._signalData(
            dbResult.entry.resolver_payload ?? {},
            dbResult.entry.id,
            resolvedBy,
          ),
        });
      }
      this._emit('resolved', dbResult.entry);
    } else {
      this._emit('batch-item', dbResult.entry);
    }
    return {
      ok: true,
      outcome: dbResult.outcome,
      remaining: dbResult.remaining,
      entry: dbResult.entry,
    };
  }

  /**
   * Fills ONE declared item of a batch escalation (a wait created with
   * `condition(signalId, { batch: [...] })` or a standalone `create()` with
   * `batch`). One atomic statement: the payload lands in
   * `envelope.batch_items[itemKey]` only while `itemKey` is still pending,
   * the `batch_pending`/`batch_count` facets recompute, and — on the LAST
   * item — the row resolves with the assembled collection as its
   * `resolver_payload` and the waiting workflow's wake commits WITH the
   * fill (same durability contract as `resolve()`). The caller that lands
   * the last item learns it from `outcome: 'completed'`. On a row whose wait
   * declared `wakeOnFill` for this key, the same statement resolves the row
   * early and the waiter wakes with the items filled so far, `$filled`,
   * `$filledAt`, `$filledBy`, and `$trigger: 'fill'` (outcome `woke`,
   * `remaining` > 0).
   *
   * Fills are claim-agnostic by default — a batch accumulates contributions
   * from multiple principals. Pass `assertClaim` to opt into the same
   * claim-lock assertion as `resolve()`. Pass `metadata` to merge an outcome
   * patch into the row's GIN-indexed metadata in the same UPDATE (reserved
   * batch keys cannot be overridden). Pass `actor` to record who filled
   * the item under `envelope.batch_filled_by[itemKey]` in the same UPDATE.
   * Pass `resolvedBy` on submissions to deliver `$resolution` provenance
   * with the completing item's signal.
   *
   * A duplicate submission of an already-filled key returns
   * `outcome: 'duplicate-item'` without touching the row — safe under
   * webhook retries.
   */
  async resolveBatchItem(
    params: ResolveBatchItemParams,
    namespace?: string,
  ): Promise<ResolveBatchItemResult> {
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //pre-build the wake with a placeholder payload — the store overwrites
    //the {data,data} slot with the assembled collection inside the fill
    //statement, so the wake commits WITH the completing fill
    let wakeCommand: EscalationWakeCommand | null = null;
    const preview = params.id
      ? await store.getEscalation(params.id, params.namespace)
      : await store.getEscalationBySignalKey(
          params.signalKey,
          params.namespace,
        );
    if (preview?.signal_key) {
      wakeCommand = await this._buildWakeCommand(
        ns,
        preview.topic,
        preview.signal_key,
        {},
      );
    }

    const dbResult = await store.resolveEscalationBatchItem(
      params,
      wakeCommand ?? undefined,
      preview ? this._batchResolutionJson(preview.id, params.resolvedBy) : null,
    );
    return this._settleBatchItemResult(ns, dbResult, params.resolvedBy);
  }

  /**
   * Batch-item fill selecting the row by metadata facet — the highest
   * priority pending row whose `metadata` contains the key/value, mirroring
   * `resolveByMetadata()`'s selector semantics. See {@link resolveBatchItem}
   * for the fill contract.
   */
  async resolveBatchItemByMetadata(
    params: ResolveBatchItemByMetadataParams,
    namespace?: string,
  ): Promise<ResolveBatchItemResult> {
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //peek the row the fill is expected to lock; forSignalKey pins the wake
    //to that row, so a different row winning the race falls through to
    //post-commit delivery using the winner's own committed collection
    let wakeCommand: EscalationWakeCommand | null = null;
    const preview = await store.peekEscalationByMetadata({
      key: params.key,
      value: params.value,
      roles: params.roles,
      namespace: params.namespace,
    });
    if (preview?.signalKey) {
      wakeCommand = await this._buildWakeCommand(
        ns,
        preview.topic,
        preview.signalKey,
        {},
      );
    }

    const dbResult = await store.resolveEscalationBatchItemByMetadata(
      params,
      wakeCommand ?? undefined,
      preview ? this._batchResolutionJson(preview.id, params.resolvedBy) : null,
    );
    return this._settleBatchItemResult(ns, dbResult, params.resolvedBy);
  }

  /**
   * Flags ONE pending key of a batch escalation (for example, `Missing`).
   * One atomic statement writes `envelope.batch_flags[itemKey]` with the
   * label, optional payload and actor, and the database clock, only while
   * the row and the key are pending. The key stays pending: a later fill
   * still lands and still counts toward completion.
   *
   * On a row whose wait declared `wakeOnFlag`, the same statement resolves
   * the row and the waiter wakes with the items filled so far, `$flags`,
   * and `$trigger: 'flag'` (outcome `completed`); the wake commits with the
   * resolve, as on a completing fill. Otherwise the outcome is `flagged`
   * and the wait continues. Flagging a flagged key replaces its flag.
   */
  async flagBatchItem(
    params: FlagBatchItemParams,
    namespace?: string,
  ): Promise<FlagBatchItemResult> {
    assertBatchFlagParams(params);
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //the wake is built only for a row that declared wakeOnFlag at creation;
    //the declaration never changes, so the preview decides it safely
    const preview = params.id
      ? await store.getEscalation(params.id, params.namespace)
      : await store.getEscalationBySignalKey(
          params.signalKey,
          params.namespace,
        );
    let wakeCommand: EscalationWakeCommand | null = null;
    if (
      preview?.signal_key &&
      preview.envelope?.[ESCALATION_BATCH_WAKE_ON_FLAG_KEY] === true
    ) {
      wakeCommand = await this._buildWakeCommand(
        ns,
        preview.topic,
        preview.signal_key,
        {},
      );
    }

    const dbResult = await store.flagEscalationBatchItem(
      params,
      wakeCommand ?? undefined,
      preview ? this._batchResolutionJson(preview.id, params.resolvedBy) : null,
    );
    if (!dbResult.ok) return dbResult;
    if (dbResult.outcome === 'completed') {
      if (dbResult.signalKey && !dbResult.wakeEnqueued) {
        await this._deliverEscalationSignal(ns, dbResult.topic, {
          id: dbResult.signalKey,
          data: this._signalData(
            dbResult.entry.resolver_payload ?? {},
            dbResult.entry.id,
            params.resolvedBy,
          ),
        });
      }
      this._emit('resolved', dbResult.entry);
    } else {
      this._emit('flagged', dbResult.entry);
    }
    return { ok: true, outcome: dbResult.outcome, entry: dbResult.entry };
  }

  /**
   * Clears ONE key's flag while the row is pending ("found it"). Only that
   * key's entry is removed; items, pending keys and status are untouched.
   * A key without a flag answers `not-flagged`.
   */
  async unflagBatchItem(
    params: UnflagBatchItemParams,
    namespace?: string,
  ): Promise<UnflagBatchItemResult> {
    if (typeof params.itemKey !== 'string' || params.itemKey.length === 0) {
      throw new Error('itemKey must be a non-empty string');
    }
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const result = await (hm.engine.store as any).unflagEscalationBatchItem(
      params,
    );
    if (result.ok) this._emit('unflagged', result.entry);
    return result;
  }

  // ─── Open accumulation ──────────────────────────────────────────────────────

  private async _previewAccumulateRow(
    store: any,
    selector: {
      id?: string;
      signalKey?: string;
      key?: string;
      value?: unknown;
      roles?: string[];
    },
    namespace?: string,
  ): Promise<{
    id: string;
    signalKey: string | null;
    topic: string | null;
  } | null> {
    if (selector.id) {
      const row = await store.getEscalation(selector.id, namespace);
      return row
        ? { id: row.id, signalKey: row.signal_key, topic: row.topic }
        : null;
    }
    if (selector.signalKey) {
      const row = await store.getEscalationBySignalKey(
        selector.signalKey,
        namespace,
      );
      return row
        ? { id: row.id, signalKey: row.signal_key, topic: row.topic }
        : null;
    }
    if (selector.key !== undefined) {
      const peek = await store.peekEscalationByMetadata({
        key: selector.key,
        value: selector.value,
        roles: selector.roles,
        namespace,
      });
      return peek
        ? { id: peek.id, signalKey: peek.signalKey, topic: peek.topic }
        : null;
    }
    return null;
  }

  /**
   * Pre-builds one side's wake with a placeholder payload; the store
   * rewrites the `{data,data}` slot from the committed collection inside
   * the add statement, so a completing side's wake commits WITH the add.
   */
  private async _accumulateWake(
    ns: string,
    preview: {
      id: string;
      signalKey: string | null;
      topic: string | null;
    } | null,
    resolvedBy?: ResolvedByIdentity,
  ): Promise<{
    command: EscalationWakeCommand;
    resolutionJson: string | null;
  } | null> {
    if (!preview?.signalKey) return null;
    const command = await this._buildWakeCommand(
      ns,
      preview.topic,
      preview.signalKey,
      {},
    );
    if (!command) return null;
    return {
      command,
      resolutionJson: this._batchResolutionJson(preview.id, resolvedBy),
    };
  }

  private _assertAccumulatePatch(metadata?: Record<string, unknown>): void {
    if (!metadata) return;
    for (const reserved of ACCUMULATE_RESERVED_METADATA_KEYS) {
      if (reserved in metadata) {
        throw new Error(
          `metadata key '${reserved}' is reserved for accumulate state`,
        );
      }
    }
  }

  /**
   * Shared post-statement handling for both add forms: post-commit wake
   * fallback per completed side (the committed `resolver_payload` is the
   * recovery record) and lifecycle events (`accumulated` on an interim
   * add, `resolved` on completion) for the container and the reciprocal.
   */
  private async _settleAccumulateResult(
    ns: string,
    dbResult: AccumulateItemResult & {
      wake?: {
        primary: {
          signalKey: string | null;
          topic: string | null;
          wakeEnqueued: boolean;
        };
        reciprocal?: {
          signalKey: string | null;
          topic: string | null;
          wakeEnqueued: boolean;
        };
      };
    },
    resolvedBy?: ResolvedByIdentity,
  ): Promise<AccumulateItemResult> {
    if (!dbResult.ok) return dbResult;
    const { wake, ...result } = dbResult;
    const settleSide = async (
      entry: EscalationEntry,
      side?: { wakeEnqueued: boolean },
    ) => {
      if (entry.status !== 'resolved') {
        this._emit('accumulated', entry);
        return;
      }
      if (entry.signal_key && !side?.wakeEnqueued) {
        await this._deliverEscalationSignal(ns, entry.topic, {
          id: entry.signal_key,
          data: this._signalData(
            entry.resolver_payload ?? {},
            entry.id,
            resolvedBy,
          ),
        });
      }
      this._emit('resolved', entry);
    };
    await settleSide(result.entry, wake?.primary);
    if (result.reciprocal)
      await settleSide(result.reciprocal.entry, wake?.reciprocal);
    return result;
  }

  private async _accumulateWakes(
    ns: string,
    store: any,
    primary: {
      id?: string;
      signalKey?: string;
      key?: string;
      value?: unknown;
      roles?: string[];
    },
    reciprocal: AccumulateReciprocalSelector | undefined,
    namespace: string | undefined,
    resolvedBy: ResolvedByIdentity | undefined,
  ): Promise<
    Array<{ command: EscalationWakeCommand; resolutionJson: string | null }>
  > {
    const wakes: Array<{
      command: EscalationWakeCommand;
      resolutionJson: string | null;
    }> = [];
    const first = await this._accumulateWake(
      ns,
      await this._previewAccumulateRow(store, primary, namespace),
      resolvedBy,
    );
    if (first) wakes.push(first);
    if (reciprocal) {
      const second = await this._accumulateWake(
        ns,
        await this._previewAccumulateRow(store, reciprocal, namespace),
        resolvedBy,
      );
      if (second) wakes.push(second);
    }
    return wakes;
  }

  /**
   * Adds ONE item to an accumulator escalation (a wait created with
   * `condition(signalId, { accumulate: {...} })` or a standalone `create()`
   * with `accumulate`). One atomic statement: the entry lands under
   * `envelope.accumulate_items[itemKey]` with a database-clock `at`, the
   * `accumulate_keys` / `accumulate_count` facets recompute, and, when the
   * add reaches `max` with `resolveAtMax`, the row resolves with the
   * ordered collection (`{ $accumulated, $trigger: 'count' }`) as its
   * `resolver_payload` and the waiting workflow's wake commits WITH the
   * add. The caller that completes the row learns it from
   * `outcome: 'completed'`.
   *
   * Pass `reciprocal` to write a second accumulator row in the same
   * statement, both or neither: the reciprocal holds the container's id as
   * its item key, each entry carries the other row's id as `reciprocalId`,
   * and a member row declared `accumulate: { max: 1 }` completes and wakes
   * here too. A blocked reciprocal leaves the container untouched and
   * answers `reciprocal-*`.
   *
   * Adds are claim-agnostic by default; pass `assertClaim` for the same
   * claim-lock assertion as `resolve()` on the container row. Pass
   * `metadata` to merge an outcome patch into the container's GIN-indexed
   * metadata in the same UPDATE, and `reciprocal.metadata` to merge one
   * into the reciprocal's (reserved accumulate keys are rejected).
   * A repeated key answers `duplicate-item` without touching the row
   * unless the accumulator was declared `unique: false`, which replaces
   * the entry in place.
   */
  async accumulateItem(
    params: AccumulateItemParams,
    namespace?: string,
  ): Promise<AccumulateItemResult> {
    if ((params.id ? 1 : 0) + (params.signalKey ? 1 : 0) !== 1) {
      throw new Error(
        'accumulateItem requires exactly one of `id` or `signalKey`',
      );
    }
    assertAccumulateItemKey(params.itemKey);
    this._assertAccumulatePatch(params.metadata);
    this._assertAccumulatePatch(params.reciprocal?.metadata);
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;
    const wakes = await this._accumulateWakes(
      ns,
      store,
      params,
      params.reciprocal,
      params.namespace,
      params.resolvedBy,
    );
    const dbResult = await store.accumulateEscalationItem(params, wakes);
    return this._settleAccumulateResult(ns, dbResult, params.resolvedBy);
  }

  /**
   * Add selecting the container by metadata facet: the highest priority
   * pending row whose `metadata` contains the key/value, mirroring
   * `resolveByMetadata()`'s selector. See {@link accumulateItem} for the
   * add contract.
   */
  async accumulateItemByMetadata(
    params: AccumulateItemByMetadataParams,
    namespace?: string,
  ): Promise<AccumulateItemResult> {
    assertAccumulateItemKey(params.itemKey);
    this._assertAccumulatePatch(params.metadata);
    this._assertAccumulatePatch(params.reciprocal?.metadata);
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;
    const wakes = await this._accumulateWakes(
      ns,
      store,
      params,
      params.reciprocal,
      params.namespace,
      params.resolvedBy,
    );
    const dbResult = await store.accumulateEscalationItemByMetadata(
      params,
      wakes,
    );
    return this._settleAccumulateResult(ns, dbResult, params.resolvedBy);
  }

  private _settleRemoveResult(
    dbResult: RemoveAccumulatedItemResult,
  ): RemoveAccumulatedItemResult {
    if (!dbResult.ok) return dbResult;
    this._emit('removed', dbResult.entry);
    if (dbResult.reciprocal) this._emit('removed', dbResult.reciprocal.entry);
    return dbResult;
  }

  /**
   * Removes ONE held item from a pending accumulator escalation in one
   * guarded statement: the entry leaves `accumulate_items`, the facets
   * recompute, the row stays `pending`, and the waiter is never woken.
   * Pass `reciprocal` to also remove the container's id from that row,
   * both or neither. A key that is not held answers `item-absent`.
   */
  async removeAccumulatedItem(
    params: RemoveAccumulatedItemParams,
    namespace?: string,
  ): Promise<RemoveAccumulatedItemResult> {
    if ((params.id ? 1 : 0) + (params.signalKey ? 1 : 0) !== 1) {
      throw new Error(
        'removeAccumulatedItem requires exactly one of `id` or `signalKey`',
      );
    }
    assertAccumulateItemKey(params.itemKey);
    const hm = await this._engine(
      null,
      params.namespace ?? namespace ?? APP_ID,
    );
    const dbResult = await (
      hm.engine.store as any
    ).removeAccumulatedEscalationItem(params);
    return this._settleRemoveResult(dbResult);
  }

  /** Removal selecting the container by metadata facet. See {@link removeAccumulatedItem}. */
  async removeAccumulatedItemByMetadata(
    params: RemoveAccumulatedItemByMetadataParams,
    namespace?: string,
  ): Promise<RemoveAccumulatedItemResult> {
    assertAccumulateItemKey(params.itemKey);
    const hm = await this._engine(
      null,
      params.namespace ?? namespace ?? APP_ID,
    );
    const dbResult = await (
      hm.engine.store as any
    ).removeAccumulatedEscalationItemByMetadata(params);
    return this._settleRemoveResult(dbResult);
  }

  /**
   * Full-fidelity migration: inserts an escalation row preserving the original
   * UUID and lifecycle state. Returns `null` on duplicate (idempotent).
   */
  async migrate(
    params: MigrateEscalationParams,
    namespace?: string,
  ): Promise<EscalationEntry | null> {
    const ns = params.namespace ?? namespace ?? APP_ID;
    const hm = await this._engine(null, ns);
    return (hm.engine.store as any).createEscalationForMigration(params);
  }

  /**
   * No-op in the implicit claim model — availability is computed at query time
   * from `assigned_until`. Kept for API compatibility.
   */
  async releaseExpired(namespace?: string): Promise<number> {
    const hm = await this._engine(null, namespace);
    return (hm.engine.store as any).releaseExpiredEscalations(namespace);
  }

  // ─── Bulk operations ────────────────────────────────────────────────────────

  /**
   * Bulk-claims up to `ids.length` pending escalations in one statement.
   * Returns `{ claimed, skipped }` — skipped rows are either already claimed
   * by another assignee or non-existent. Implicit-claim semantics apply.
   */
  async claimMany(
    params: ClaimManyParams,
  ): Promise<{ claimed: number; skipped: number }> {
    const hm = await this._engine(null, params.namespace);
    const { entries, skipped } = await (
      hm.engine.store as any
    ).claimManyEscalations(params);
    this._emitMany('claimed', entries, false);
    return { claimed: entries.length, skipped };
  }

  /**
   * Atomic query-form bulk claim: one UPDATE selects and claims every pending,
   * claimable row matching the selector (role/type/priority equality, metadata
   * `@>` containment). Prefer this over `list()` + `claimMany({ids})` when the
   * population is describable by filter — a row that re-parks between a search
   * and an ids-claim is invisible to the ids form but claimed by this one.
   * Returns the claimed rows.
   */
  async claimManyByQuery(
    params: ClaimManyByQueryParams,
  ): Promise<{ claimed: number; entries: EscalationEntry[] }> {
    const hm = await this._engine(null, params.namespace);
    const entries = await (hm.engine.store as any).claimManyEscalationsByQuery(
      params,
    );
    this._emitMany('claimed', entries, false);
    return { claimed: entries.length, entries };
  }

  /**
   * Bulk-reassigns pending escalations to a new role, clearing any current claim.
   * Returns the count of rows updated.
   */
  async escalateManyToRole(params: EscalateManyToRoleParams): Promise<number> {
    const hm = await this._engine(null, params.namespace);
    return (hm.engine.store as any).escalateManyEscalationsToRole(params);
  }

  /**
   * Bulk-updates priority for pending escalations. Returns the count of rows updated.
   */
  async updateManyPriority(params: UpdateManyPriorityParams): Promise<number> {
    const hm = await this._engine(null, params.namespace);
    return (hm.engine.store as any).updateManyEscalationsPriority(params);
  }

  /**
   * Bulk-resolves pending escalations by id-set. No signal delivery — intended
   * for redirect-to-triage flows where no workflow is waiting. Returns the
   * resolved rows.
   *
   * Pass `params.metadata` to merge a resolution patch into every winning
   * (still-pending) row's GIN-indexed `metadata` in the single atomic UPDATE.
   * See {@link resolve}.
   */
  /**
   * Bulk-resolves standalone escalations (rows with `signal_key = null`).
   * Rows backing a live `condition()` waiter are excluded — they stay
   * pending so a targeted `resolve()`/`cancel()` can deliver their wake;
   * bulk resolution carries no wake and would strand the workflow.
   */
  async resolveMany(params: ResolveManyParams): Promise<EscalationEntry[]> {
    const hm = await this._engine(null, params.namespace);
    const entries = await (hm.engine.store as any).resolveManyEscalations(
      params,
    );
    this._emitMany('resolved', entries);
    return entries;
  }

  /**
   * All-or-none bulk resolve with per-row payloads. Every item's escalation
   * must be pending (and, when `assertAssignee` is set, currently assigned to
   * that assignee) or NOTHING resolves — one atomic SQL statement locks the
   * rows in deterministic order, applies each row's own `resolverPayload`,
   * and commits each waiter's wake WITH its resolve (same durability contract
   * as `resolve()`). Unlike `resolveMany()`, rows backing a live `condition()`
   * waiter are first-class here: each receives its own payload as
   * `condition()`'s return value.
   *
   * On `ok: false` no row was written and `failed` lists exactly the blocking
   * rows with reasons (`not-found`, `already-resolved`, `already-cancelled`,
   * `already-expired`, `assignee-mismatch`) — rows that were themselves
   * resolvable stay pending and are not listed.
   *
   * Pass `params.metadata` to merge one shared outcome patch into every row's
   * GIN-indexed `metadata` in the same statement. Ids must be unique; an empty
   * `items` array returns `ok: true` with no entries.
   */
  async resolveAllOrNone(
    params: ResolveAllOrNoneParams,
    namespace?: string,
  ): Promise<ResolveAllOrNoneResult> {
    const ns = params.namespace ?? namespace ?? APP_ID;
    const items = params.items ?? [];
    if (!items.length) return { ok: true, entries: [] };
    const ids = items.map((i) => i.id);
    if (new Set(ids).size !== ids.length) {
      throw new Error('resolveAllOrNone: duplicate escalation ids in items');
    }
    const hm = await this._engine(null, ns);
    const store = hm.engine.store as any;

    //pre-build each waiter's wake so it commits INSIDE the resolve
    //statement; signal routing (signal_key, topic) is immutable after
    //creation, so the preview rows are authoritative for wake targeting
    const payloadById = new Map(
      items.map((i) => [i.id, i.resolverPayload ?? {}]),
    );
    const previews: EscalationEntry[] = await store.listEscalations({
      ids,
      namespace: params.namespace,
    });
    const wakeCommands: EscalationWakeCommand[] = [];
    const resolutionJsons: (string | null)[] = [];
    for (const row of previews) {
      if (!row.signal_key) continue;
      const cmd = await this._buildWakeCommand(
        ns,
        row.topic,
        row.signal_key,
        this._signalData(payloadById.get(row.id), row.id, params.resolvedBy),
      );
      if (cmd) {
        wakeCommands.push(cmd);
        resolutionJsons.push(
          this._batchResolutionJson(row.id, params.resolvedBy),
        );
      }
    }

    const dbResult = await store.resolveAllOrNoneEscalations(
      {
        items,
        namespace: params.namespace,
        metadata: params.metadata,
        assertAssignee: params.assertAssignee,
      },
      wakeCommands,
      resolutionJsons,
    );
    if (!dbResult.ok) return { ok: false, failed: dbResult.failed };

    //rows whose wake was not part of the commit (no hook rule deployed, or
    //signal routing enriched after the preview) — deliver post-commit from
    //the committed payload (an accumulator row stores its collection)
    const enqueuedKeys = new Set(wakeCommands.map((w) => w.forSignalKey));
    for (const entry of dbResult.entries) {
      if (entry.signal_key && !enqueuedKeys.has(entry.signal_key)) {
        await this._deliverEscalationSignal(ns, entry.topic, {
          id: entry.signal_key,
          data: this._signalData(
            entry.resolver_payload ?? {},
            entry.id,
            params.resolvedBy,
          ),
        });
      }
    }
    this._emitMany('resolved', dbResult.entries);
    return { ok: true, entries: dbResult.entries };
  }

  // ─── Aggregates ─────────────────────────────────────────────────────────────

  /**
   * Returns dashboard-ready escalation counts. `period` controls the window
   * used for `created` and `resolved` counts (default `'24h'`). When `roles`
   * is an empty array, all counts are zero (RBAC guard).
   */
  async stats(params?: StatsEscalationsParams): Promise<EscalationStats> {
    const hm = await this._engine(null, params?.namespace);
    return (hm.engine.store as any).escalationStats(params ?? {});
  }

  /**
   * Returns the sorted list of distinct `type` values in the escalations table.
   * Useful for populating filter dropdowns.
   */
  async listDistinctTypes(namespace?: string): Promise<string[]> {
    const hm = await this._engine(null, namespace);
    return (hm.engine.store as any).listDistinctEscalationTypes(namespace);
  }

  static async shutdown(): Promise<void> {
    for (const [_, instance] of EscalationClientService.instances) {
      (await instance).stop();
    }
    EscalationClientService.instances.clear();
  }
}
