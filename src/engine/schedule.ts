import type { MutationActions } from './mutation';
import type { ReadHandle } from './reactive';
import type { RetryPolicy } from './retry';

/**
 * Scheduled functions — server-triggered work whose effects flow through the
 * change feed, so what a schedule writes goes live to subscribers with no extra
 * wiring. The engine owns running them (and making them reactive); the trigger
 * is `@elysia/cron` via the `scheduled` plugin — cron decides *when*, the
 * engine makes the effect *live*. For durable, retryable work, a schedule can
 * call into `@absolutejs/queue` (cron enqueues; the queue guarantees it runs).
 */

/** What a scheduled function's `run` receives — read current state, write live. */
export type ScheduleContext = {
	/** Read through registered table readers (unscoped — schedules are trusted). */
	db: ReadHandle;
	/**
	 * Persist + emit changes, exactly like a mutation handler: every
	 * insert/update/delete goes live as one atomic batch. Write permission rules
	 * are not applied (a schedule is trusted server code).
	 */
	actions: MutationActions;
};

export type ScheduleDefinition = {
	/** Schedule name — its identity (the cron job is registered under it). */
	name: string;
	/**
	 * Cron pattern (`@elysia/cron` / croner syntax; the optional 6th leading
	 * field is seconds), e.g. `'0 8 * * 1'` (Mondays 08:00) or `'*\/5 * * * * *'`
	 * (every 5 seconds).
	 */
	pattern: string;
	/** The work to run on each fire. Writes via `ctx.actions` go live. */
	run: (ctx: ScheduleContext) => Promise<void> | void;
	/**
	 * Opt-in retry of the whole handler on classified-as-retryable errors —
	 * same shape and defaults as {@link MutationDefinition.retry}. When set
	 * and `run` throws a retryable error, the engine discards the buffered
	 * changes, awaits a backoff, and re-runs the handler with a fresh
	 * transaction. The handler MUST be idempotent under retry (external
	 * side effects fire more than once).
	 *
	 * For per-item retry (e.g. one of many emails failing), write that
	 * loop inside the handler — this outer retry covers transient
	 * infrastructure failures of the whole fire, not per-item logic.
	 */
	retry?: RetryPolicy;
};

/**
 * Define a scheduled function. Identity at runtime (for type inference). Register
 * it with {@link SyncEngine.registerSchedule} and wire the triggers with the
 * `scheduled` Elysia plugin.
 */
export const defineSchedule = (
	definition: ScheduleDefinition
): ScheduleDefinition => definition;

export type SyncOccurrence = {
	tenant: string;
	id: string;
	configuration: string;
	generation: number;
	key: string;
	input: string;
	due: number;
	expires: number;
};
export type SyncDispatch = SyncOccurrence & {
	signal: AbortSignal;
	authorize: () => Promise<void>;
};
export type ManagedSyncOptions = {
	tenant: string;
	id: string;
	configuration: string;
	engine: import('./syncEngine').SyncEngine;
	run: (
		context: ScheduleContext & { occurrence: SyncDispatch }
	) => Promise<void>;
	lookup: (
		o: SyncOccurrence
	) => Promise<'complete' | 'unknown' | 'no-effect'>;
};
/** Queue owns admission and retry. Managed handlers never enter the local cron registry. */
export function createManagedSyncTask(options: ManagedSyncOptions) {
	const { tenant, id, configuration, engine, run, lookup } = options;
	if (
		!tenant?.trim() ||
		!id?.trim() ||
		!configuration?.trim() ||
		typeof engine.runManagedSchedule !== 'function' ||
		typeof run !== 'function' ||
		typeof lookup !== 'function'
	)
		throw Error('Invalid managed Sync task');
	function check(o: Omit<SyncOccurrence, 'input'>) {
		if (
			o.tenant !== tenant ||
			o.id !== id ||
			o.configuration !== configuration
		)
			throw Error('Wrong Sync schedule');
	}
	return Object.freeze({
		prepare: async (slot: Omit<SyncOccurrence, 'input'>) => {
			check(slot);
			return configuration;
		},
		execute: async (o: SyncDispatch) => {
			check(o);
			if (o.input !== configuration) throw Error('Stale Sync input');
			await o.authorize();
			await engine.runManagedSchedule!(o, run);
		},
		lookup: async (o: SyncOccurrence) => {
			check(o);
			if (o.input !== configuration) throw Error('Stale Sync input');
			return lookup(o);
		}
	});
}
