/**
 * Checks over what the engine, adapters and packs record in the Sync health
 * log (`./healthLog`): the cluster bus, re-reads after a change, change
 * source reads, pack stores, outgoing sends and CRDT state.
 *
 * Each part (a key such as `publish` or `digest.send`) is judged by itself,
 * so one that always fails can't hide behind the others. Refused credentials
 * or missing tables fail at once; anything else fails after `failAfter` in a
 * row or when half of at least five calls fail, and warns on any failure in
 * the window.
 */
import type {
	CheckResult,
	HealthCheckDefinition,
	HealthDescription,
	HealthStatus
} from '@absolutejs/health';
import {
	syncCounts,
	syncHealthEvents,
	type SyncFailureKind,
	type SyncHealthEvent,
	type SyncHealthSeries
} from './healthLog';

export type SyncLogCheckName =
	| 'sync_bus'
	| 'sync_crdt'
	| 'sync_pack_delivery'
	| 'sync_pack_stores'
	| 'sync_refetch'
	| 'sync_source_reads';

export type SyncLogCheckOptions = {
	/** The window failures are counted over. Default 15 min. */
	windowMs?: number;
	/** Failures in a row that fail a check. Default 3. */
	failAfter?: number;
	/** Leave out checks for parts the app doesn't use. */
	exclude?: readonly SyncLogCheckName[];
	/** Per check: change its title, impact, audience, group or summary. */
	describe?: Partial<Record<SyncLogCheckName, Partial<HealthDescription>>>;
};

const SOURCE = '@absolutejs/sync';
const MINUTE = 60_000;
const BROKEN_SHARE = 0.5;
const ATTEMPTS_TO_JUDGE = 5;
const LASTING: readonly SyncHealthEvent['kind'][] = ['credentials', 'schema'];
const REASONS: Partial<Record<SyncFailureKind, string>> = {
	busy: ': it is rate limiting or out of capacity',
	conflict: ': writes keep colliding',
	credentials: ': it refuses the app’s credentials',
	down: ': it can’t be reached',
	empty: ': nothing received it',
	expired: ': what it holds has expired',
	full: ': it is out of space',
	invalid: ': it returns data Sync can’t use',
	permission: ': it refuses the app’s role',
	readonly: ': it only accepts reads',
	rejected: ': it refuses the request',
	schema: ': its tables are missing or out of date',
	timeout: ': it doesn’t answer in time'
};

const verdict = (
	status: HealthStatus,
	message: string,
	observed: Record<string, unknown>
): CheckResult => ({ message, observed, status });

const failuresInRow = (events: readonly SyncHealthEvent[]) =>
	events.slice(events.findLastIndex((event) => event.ok) + 1);

const times = (count: number) => `${count} ${count === 1 ? 'time' : 'times'}`;

const reason = (events: readonly SyncHealthEvent[]) => {
	const [first] = events;
	return first &&
		first.kind !== 'success' &&
		events.every((event) => event.kind === first.kind)
		? (REASONS[first.kind] ?? '')
		: '';
};

const CHECKS: readonly {
	name: SyncLogCheckName;
	series: SyncHealthSeries;
	description: Omit<HealthDescription, 'source'>;
	failed: string;
	working: string;
}[] = [
	{
		description: {
			audience: 'team',
			impact: 'partial_outage',
			summary:
				'Publishing to the cluster bus fails, so changes made on one server don’t reach people connected to another.',
			title: 'Sync cluster bus'
		},
		failed: 'The cluster bus failed',
		name: 'sync_bus',
		series: 'bus',
		working: 'The cluster bus answers'
	},
	{
		description: {
			audience: 'team',
			impact: 'partial_outage',
			summary:
				'A saved change could not be re-read for the people watching it, so their pages fall behind until they reload. The write itself is saved.',
			title: 'Sync live re-reads'
		},
		failed: 'Re-reading changed data failed',
		name: 'sync_refetch',
		series: 'refetch',
		working: 'Changes reach open pages'
	},
	{
		description: {
			audience: 'team',
			impact: 'partial_outage',
			summary:
				'A change source (a queue subscription, a revisions table) fails to read, so outside changes stop arriving.',
			title: 'Sync change source reads'
		},
		failed: 'Reading a change source failed',
		name: 'sync_source_reads',
		series: 'source',
		working: 'Change sources read'
	},
	{
		description: {
			audience: 'team',
			impact: 'partial_outage',
			summary:
				'A Sync pack’s store (comments, notifications, triage, digests) fails, so that feature can’t load or save.',
			title: 'Sync pack stores'
		},
		failed: 'A pack store failed',
		name: 'sync_pack_stores',
		series: 'store',
		working: 'Pack stores answer'
	},
	{
		description: {
			audience: 'team',
			impact: 'degraded',
			summary:
				'Sending from a Sync pack fails (digest emails, mention alerts), so people miss them.',
			title: 'Sync pack delivery'
		},
		failed: 'Sending failed',
		name: 'sync_pack_delivery',
		series: 'send',
		working: 'Sends go out'
	},
	{
		description: {
			audience: 'team',
			impact: 'degraded',
			summary:
				'Stored collaborative documents can’t be decoded, so the people editing them can’t open or save them.',
			title: 'Sync collaborative documents'
		},
		failed: 'A collaborative document could not be read',
		name: 'sync_crdt',
		series: 'crdt',
		working: 'Collaborative documents decode'
	}
];

export const createSyncLogChecks = (
	options: SyncLogCheckOptions & {
		now: () => number;
		grace: (result: CheckResult) => CheckResult;
		group?: string;
	}
): HealthCheckDefinition[] => {
	const windowMs = options.windowMs ?? 15 * MINUTE;
	const failAfter = options.failAfter ?? 3;
	const excluded = new Set(options.exclude ?? []);
	const inWindow = `in the last ${Math.round(windowMs / MINUTE)} min`;

	const judge = (
		series: SyncHealthSeries,
		words: { failed: string; working: string }
	): CheckResult => {
		const since = options.now() - windowMs;
		const events = syncHealthEvents(series).filter(
			(event) => event.at >= since
		);
		const byPart = Map.groupBy(events, (event) => event.key);
		const parts = [...byPart].map(([key, own]) => {
			const counts = syncCounts(series, key, since);
			return {
				counts,
				failures: own.filter((event) => !event.ok),
				key,
				row: failuresInRow(own),
				share: counts.failed / Math.max(1, counts.failed + counts.ok)
			};
		});
		const worst = parts.toSorted((a, b) => b.row.length - a.row.length);
		const observed = {
			failing: parts
				.filter((part) => part.failures.length > 0)
				.map((part) => part.key),
			failures: parts.reduce((sum, part) => sum + part.counts.failed, 0),
			failuresInRow: worst[0]?.row.length ?? 0,
			successes: parts.reduce((sum, part) => sum + part.counts.ok, 0),
			windowMs
		};
		const named = (key: string, text: string) => `${text} (${key})`;
		const stays = worst.find(({ row }) => {
			const last = row.at(-1);
			return last !== undefined && LASTING.includes(last.kind);
		});
		if (stays)
			return verdict(
				'fail',
				named(
					stays.key,
					`${words.failed}${reason(stays.row.slice(-1))}`
				),
				observed
			);
		const [longest] = worst;
		if (longest && longest.row.length >= failAfter)
			return verdict(
				'fail',
				named(
					longest.key,
					`${words.failed} ${times(longest.row.length)} in a row${reason(longest.row)}`
				),
				observed
			);
		const message = (part: (typeof parts)[number]) =>
			named(
				part.key,
				`${words.failed} ${times(part.counts.failed)} ${inWindow}${reason(part.failures)}`
			);
		const broken = parts.find(
			({ counts, share }) =>
				counts.failed + counts.ok >= ATTEMPTS_TO_JUDGE &&
				share >= BROKEN_SHARE
		);
		if (broken) return verdict('fail', message(broken), observed);
		const some = parts.find(({ failures }) => failures.length > 0);
		if (some) return verdict('warn', message(some), observed);
		return verdict(
			'pass',
			parts.length > 0 ? words.working : 'nothing recorded yet',
			observed
		);
	};

	return CHECKS.filter(({ name }) => !excluded.has(name)).map(
		({ description, failed, name, series, working }) => {
			const audience =
				options.describe?.[name]?.audience ?? description.audience;
			return {
				check: () => options.grace(judge(series, { failed, working })),
				describe: {
					...description,
					...(options.group &&
						audience === 'public' && { group: options.group }),
					...options.describe?.[name],
					audience,
					source: SOURCE
				},
				kind: 'readiness',
				name
			};
		}
	);
};
