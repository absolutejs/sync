/**
 * `@absolutejs/sync/health` — the Sync engine's own health checks, for
 * `@absolutejs/health`. Each check is described, so a status page can
 * import it: what it is called, what a failure means for users, and
 * whether the public sees it.
 *
 *   const checker = createHealthChecker({
 *     checks: [...createSyncHealthChecks(engine)]
 *   });
 *
 * Quiet is never broken. A feed with no changes is healthy; a feed whose
 * source dropped its connection, or whose heartbeat did not come back,
 * is not. Every check reads evidence, never silence.
 */
import type { CheckResult, HealthCheckDefinition } from '@absolutejs/health';
import type { DeliveryProbeOptions } from './engine/deliveryProbe';
import { probeSyncDelivery } from './engine/deliveryProbe';
import type { EngineActivity, EngineMetrics } from './engine/devtools';
import type {
	ClusterProbeOptions,
	ClusterProbeReport
} from './engine/clusterProbe';
import type { SourceProbeResult } from './engine/types';
import { syncFailureKind } from './healthLog';
import { createSyncLogChecks, type SyncLogCheckOptions } from './logChecks';

export * from './healthLog';
export type { SyncLogCheckName, SyncLogCheckOptions } from './logChecks';

/** The parts of a `SyncEngine` the checks read. */
export type SyncHealthEngine = {
	metrics: () => EngineMetrics;
	probeSources: (options?: {
		timeoutMs?: number;
		signal?: AbortSignal;
	}) => Promise<SourceProbeResult[]>;
	probeCluster: (options: ClusterProbeOptions) => Promise<ClusterProbeReport>;
	onActivity: (listener: (event: EngineActivity) => void) => () => void;
};

export type SyncHealthOptions = {
	/** Public name of live updates. Default `'Live updates'`. */
	title?: string;
	/** Suggested status page heading for the public checks. */
	group?: string;
	/** After start, how long a check that cannot know yet passes. Default 2 min. */
	graceMs?: number;
	/** How often sources are probed end to end; results are reused in between. Default 30 s. */
	probeEveryMs?: number;
	/** How long a heartbeat may take to come back. Default 5 s. */
	probeTimeoutMs?: number;
	/** The window failure rates are measured over. Default 5 min. */
	windowMs?: number;
	/** Mutation failure share that warns / fails, once at least `minAttempts`
	 *  ran in the window. Default 5 % / 25 % of at least 5. */
	writes?: { warnRatio?: number; failRatio?: number; minAttempts?: number };
	/** A migration fence held longer than this fails writes. Default 10 min. */
	fenceFailAfterMs?: number;
	/** A client offline for this long should still resume without a full
	 *  reload; a change log that turns over faster warns. Default 1 min. */
	resumeWindowMs?: number;
	/** Opt in: prove committed rows reach clients with a canary row (see
	 *  `probeSyncDelivery`). Runs at most every `everyMs` (default 5 min). */
	delivery?: Omit<DeliveryProbeOptions, 'signal'> & { everyMs?: number };
	/** Opt in: prove every expected peer answers on the cluster bus. */
	cluster?: {
		expectedPeers: () => readonly string[];
		everyMs?: number;
		timeoutMs?: number;
	};
	/** The checks over what the engine, adapters and packs record (cluster
	 *  bus, re-reads after a change, change source reads, pack stores,
	 *  sends, collaborative documents). */
	log?: SyncLogCheckOptions;
	/** For tests. */
	now?: () => number;
};

/* `sync_feed` is public: a driver's message can carry a host, a user or a
 * database name, so the public message says only what kind of failure it is.
 * The full text stays in `observed`, which status pages don't show. */
const KIND_WORDS: Record<string, string> = {
	busy: 'it is out of capacity',
	credentials: 'it refuses the app’s credentials',
	down: 'it can’t be reached',
	permission: 'it refuses the app’s role',
	schema: 'its tables are missing',
	timeout: 'it doesn’t answer in time'
};
const publicReason = (text: string | null | undefined) => {
	if (!text) return '';
	const words = KIND_WORDS[syncFailureKind(new Error(text))];
	return words ? `: ${words}` : '';
};

const SOURCE = '@absolutejs/sync';
const MINUTE = 60_000;

type Snapshot = { at: number; completed: number; failed: number };

const percent = (value: number) => `${Math.round(value * 100)}%`;

/** Runs `work` at most every `everyMs`, sharing the answer in between. */
const reuse = <T>(
	everyMs: number,
	now: () => number,
	work: () => Promise<T>
) => {
	let last: { at: number; value: Promise<T> } | undefined;
	return () => {
		const at = now();
		if (last === undefined || at - last.at >= everyMs) {
			const value = work();
			last = { at, value };
			// A failed run is retried at the next check, not reused.
			value.catch(() => {
				last = undefined;
			});
		}
		return last.value;
	};
};

export const createSyncHealthChecks = (
	engine: SyncHealthEngine,
	options: SyncHealthOptions = {}
): HealthCheckDefinition[] => {
	const now = options.now ?? Date.now;
	const graceMs = options.graceMs ?? 2 * MINUTE;
	const probeTimeoutMs = options.probeTimeoutMs ?? 5000;
	const windowMs = options.windowMs ?? 5 * MINUTE;
	const title = options.title ?? 'Live updates';
	const group = options.group;
	const starting = () => engine.metrics().uptimeMs < graceMs;
	const grace = (result: CheckResult): CheckResult =>
		result.status !== 'pass' && starting()
			? {
					message: `starting: ${result.message ?? result.status}`,
					observed: { ...result.observed, wouldBe: result.status },
					status: 'pass'
				}
			: result;

	const probeSources = reuse(options.probeEveryMs ?? 30_000, now, () =>
		engine.probeSources({ timeoutMs: probeTimeoutMs })
	);

	const feed: HealthCheckDefinition = {
		check: async () => {
			const { source } = engine.metrics();
			if (source.sources.length === 0)
				return {
					message:
						'no change source: changes come from this app’s own writes',
					observed: { sources: 0 },
					status: 'pass'
				};
			const down = source.sources.filter(
				(entry) => entry.connected === false
			);
			if (down.length > 0)
				return grace({
					message: down
						.map(
							(entry) =>
								`${entry.name} is not receiving${publicReason(entry.lastError)}`
						)
						.join('; '),
					observed: {
						sources: source.sources.map(
							({ lastError, ...entry }) => ({
								...entry,
								lastError: lastError
									? syncFailureKind(new Error(lastError))
									: lastError
							})
						)
					},
					status: 'fail'
				});
			const probes = await probeSources();
			const failed = probes.filter((probe) => !probe.ok);
			if (failed.length > 0)
				return grace({
					message: failed
						.map(
							(probe) =>
								`${probe.name}: heartbeat failed${publicReason(probe.error)}`
						)
						.join('; '),
					observed: {
						probes: probes.map(({ error, ...probe }) => ({
							...probe,
							error: error
								? syncFailureKind(new Error(error))
								: error
						}))
					},
					status: 'fail'
				});
			const untested = source.sources
				.filter((entry) => !entry.probeable)
				.map((entry) => entry.name);
			const slowest = Math.max(
				0,
				...probes.map((probe) => probe.latencyMs)
			);
			return {
				message:
					probes.length > 0
						? `heartbeat came back in ${slowest} ms${untested.length > 0 ? `; not testable end to end: ${untested.join(', ')}` : ''}`
						: `connected; not testable end to end: ${untested.join(', ')}`,
				observed: {
					changesReceived: source.changesReceived,
					lastChangeAgeMs: source.lastChangeAgeMs,
					probes
				},
				status: 'pass'
			};
		},
		describe: {
			audience: 'public',
			group,
			impact: 'partial_outage',
			source: SOURCE,
			summary: 'Changes stop appearing until people reload.',
			title
		},
		kind: 'readiness',
		name: 'sync_feed',
		timeoutMs: probeTimeoutMs + 1000
	};

	const snapshots: Snapshot[] = [];
	const writeLimits = {
		failRatio: 0.25,
		minAttempts: 5,
		warnRatio: 0.05,
		...options.writes
	};
	const writes: HealthCheckDefinition = {
		check: () => {
			const metrics = engine.metrics();
			const at = now();
			snapshots.push({
				at,
				completed: metrics.mutations.completed,
				failed: metrics.mutations.failed
			});
			while (
				snapshots.length > 1 &&
				(snapshots[1]?.at ?? at) <= at - windowMs
			)
				snapshots.shift();
			const first = snapshots[0] ?? { at, completed: 0, failed: 0 };
			const completed = metrics.mutations.completed - first.completed;
			const failed = metrics.mutations.failed - first.failed;
			const attempts = completed + failed;
			const ratio = attempts === 0 ? 0 : failed / attempts;
			const observed = {
				attempts,
				failed,
				fences: metrics.fences,
				ratio,
				windowMs: at - first.at
			};
			if (metrics.fences.active > 0) {
				const held =
					metrics.fences.reason === null
						? ''
						: `: ${metrics.fences.reason}`;
				return {
					message: `writes are paused by a migration fence${held}`,
					observed,
					status: 'warn'
				};
			}
			if (attempts < writeLimits.minAttempts)
				return {
					message: `${attempts} writes in the window`,
					observed,
					status: 'pass'
				};
			const status =
				ratio >= writeLimits.failRatio
					? 'fail'
					: ratio >= writeLimits.warnRatio
						? 'warn'
						: 'pass';
			return {
				message: `${failed} of ${attempts} writes failed (${percent(ratio)})`,
				observed,
				status
			};
		},
		describe: {
			audience: 'team',
			impact: 'partial_outage',
			source: SOURCE,
			summary: 'Saving through Sync fails for some people.',
			title: 'Sync writes'
		},
		kind: 'readiness',
		name: 'sync_writes'
	};

	// A fence that never lifts stops every write: track how long one is held.
	let fencedSince: number | null = null;
	const fenceFailAfterMs = options.fenceFailAfterMs ?? 10 * MINUTE;
	const fence: HealthCheckDefinition = {
		check: () => {
			const { fences } = engine.metrics();
			if (fences.active === 0) {
				fencedSince = null;
				return {
					message: 'no fence',
					observed: { active: 0 },
					status: 'pass'
				};
			}
			fencedSince ??= now();
			const held = now() - fencedSince;
			return {
				message: `writes held by ${fences.active} fence(s) for ${Math.round(held / 1000)} s${fences.reason ? `: ${fences.reason}` : ''}`,
				observed: { ...fences, heldMs: held },
				status: held >= fenceFailAfterMs ? 'fail' : 'warn'
			};
		},
		describe: {
			audience: 'team',
			impact: 'major_outage',
			source: SOURCE,
			summary: 'A migration fence was left in place: no one can save.',
			title: 'Sync migration fence'
		},
		kind: 'readiness',
		name: 'sync_fence'
	};

	const queue: HealthCheckDefinition = {
		check: () => {
			const { limits, mutations } = engine.metrics();
			const observed = {
				inFlight: mutations.inFlight,
				limit: limits.mutationQueueLimit,
				queued: mutations.queued
			};
			if (limits.mutationQueueLimit === null)
				return {
					message: `${mutations.queued} writes waiting, ${mutations.inFlight} running`,
					observed,
					status: 'pass'
				};
			const share = mutations.queued / limits.mutationQueueLimit;
			const status =
				share >= 0.9 ? 'fail' : share >= 0.5 ? 'warn' : 'pass';
			return {
				message: `${mutations.queued} of ${limits.mutationQueueLimit} write slots waiting (${percent(share)})`,
				observed,
				status
			};
		},
		describe: {
			audience: 'team',
			impact: 'degraded',
			source: SOURCE,
			summary: 'Saves wait in line; at the limit new ones are refused.',
			title: 'Sync write queue'
		},
		kind: 'readiness',
		name: 'sync_write_queue'
	};

	const resumeWindowMs = options.resumeWindowMs ?? MINUTE;
	const resume: HealthCheckDefinition = {
		check: () => {
			const { changeLog } = engine.metrics();
			const observed = { ...changeLog, resumeWindowMs };
			const full = changeLog.entries >= changeLog.capacity;
			if (
				!full ||
				changeLog.oldestAgeMs === null ||
				changeLog.oldestAgeMs >= resumeWindowMs
			)
				return {
					message: `${changeLog.entries} of ${changeLog.capacity} changes kept`,
					observed,
					status: 'pass'
				};
			return {
				message: `the change log holds only the last ${Math.round(changeLog.oldestAgeMs / 1000)} s: a client offline longer reloads everything`,
				observed,
				status: 'warn'
			};
		},
		describe: {
			audience: 'team',
			impact: 'degraded',
			source: SOURCE,
			summary:
				'Reconnecting clients reload everything instead of catching up; raise changeLogSize.',
			title: 'Sync resume window'
		},
		kind: 'readiness',
		name: 'sync_resume_window'
	};

	const subscriptions: HealthCheckDefinition = {
		check: () => {
			const { limits, subscriptions: subs } = engine.metrics();
			if (limits.subscriptionLimit === null)
				return {
					message: `${subs.total} subscriptions`,
					observed: { total: subs.total },
					status: 'pass'
				};
			const [busiest, count] = Object.entries(subs.byTenant).sort(
				(a, b) => b[1] - a[1]
			)[0] ?? [null, 0];
			const share = count / limits.subscriptionLimit;
			return {
				message:
					busiest === null
						? `${subs.total} subscriptions`
						: `busiest tenant holds ${count} of ${limits.subscriptionLimit} subscriptions (${percent(share)})`,
				observed: {
					busiest,
					count,
					limit: limits.subscriptionLimit,
					total: subs.total
				},
				status: share >= 0.9 ? 'warn' : 'pass'
			};
		},
		describe: {
			audience: 'team',
			impact: 'degraded',
			source: SOURCE,
			summary:
				'A tenant near its subscription limit will have new subscriptions refused.',
			title: 'Sync subscriptions'
		},
		kind: 'readiness',
		name: 'sync_subscriptions'
	};

	// Schedule outcomes arrive as events; count them over the window.
	const scheduleRuns: { at: number; ok: boolean; name: string }[] = [];
	engine.onActivity((event) => {
		if (event.type !== 'schedule') return;
		scheduleRuns.push({
			at: event.at,
			name: event.name,
			ok: event.status === 'ok'
		});
		if (scheduleRuns.length > 1000) scheduleRuns.shift();
	});
	const schedules: HealthCheckDefinition = {
		check: () => {
			const since = now() - windowMs;
			const recent = scheduleRuns.filter((run) => run.at >= since);
			const failed = recent.filter((run) => !run.ok);
			const observed = { failed: failed.length, runs: recent.length };
			if (failed.length === 0)
				return {
					message: `${recent.length} scheduled runs, none failed`,
					observed,
					status: 'pass'
				};
			const names = [...new Set(failed.map((run) => run.name))].join(
				', '
			);
			const status =
				failed.length === recent.length && failed.length >= 3
					? 'fail'
					: 'warn';
			return {
				message: `${failed.length} of ${recent.length} scheduled runs failed: ${names}`,
				observed,
				status
			};
		},
		describe: {
			audience: 'team',
			impact: 'degraded',
			source: SOURCE,
			summary: 'Scheduled Sync work is failing.',
			title: 'Sync schedules'
		},
		kind: 'readiness',
		name: 'sync_schedules'
	};

	const checks: HealthCheckDefinition[] = [
		feed,
		writes,
		fence,
		queue,
		resume,
		subscriptions,
		schedules
	];

	if (options.delivery !== undefined) {
		const { everyMs = 5 * MINUTE, ...delivery } = options.delivery;
		const run = reuse(everyMs, now, () => probeSyncDelivery(delivery));
		checks.push({
			check: async () => {
				const report = await run();
				const ok =
					report.outcome === 'complete' &&
					report.delivered === report.expected &&
					report.cleanup !== 'unverified';
				return grace({
					message: ok
						? `a committed canary reached ${report.delivered} of ${report.expected} clients`
						: `canary ${report.outcome}: reached ${report.delivered} of ${report.expected} clients, cleanup ${report.cleanup}`,
					observed: { ...report },
					status: ok ? 'pass' : 'fail'
				});
			},
			describe: {
				audience: 'public',
				group,
				impact: 'partial_outage',
				source: SOURCE,
				summary:
					'Saved changes do not reach people who have the page open.',
				title: `${title} delivery`
			},
			kind: 'readiness',
			name: 'sync_delivery',
			timeoutMs: (delivery.timeoutMs ?? 5000) + 6000
		});
	}

	if (options.cluster !== undefined) {
		const {
			everyMs = MINUTE,
			expectedPeers,
			timeoutMs = 3000
		} = options.cluster;
		const run = reuse(everyMs, now, () =>
			engine.probeCluster({ expectedPeers: expectedPeers(), timeoutMs })
		);
		checks.push({
			check: async () => {
				const report = await run();
				const ok =
					report.outcome === 'complete' &&
					report.received >= report.expected;
				return grace({
					message: ok
						? `${report.received} of ${report.expected} peers answered`
						: `cluster ${report.outcome}: ${report.received} of ${report.expected} peers answered`,
					observed: { ...report },
					status: ok ? 'pass' : 'fail'
				});
			},
			describe: {
				audience: 'team',
				impact: 'partial_outage',
				source: SOURCE,
				summary:
					'Changes made on one server do not reach people connected to another.',
				title: 'Sync cluster'
			},
			kind: 'readiness',
			name: 'sync_cluster',
			timeoutMs: timeoutMs + 1000
		});
	}

	checks.push(...createSyncLogChecks({ ...options.log, group, grace, now }));

	return checks;
};
