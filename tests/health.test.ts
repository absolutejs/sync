import { checkpoint } from './checkpointFixture';
import { describe, expect, test } from 'bun:test';
import { createHealthChecker } from '@absolutejs/health';
import { postgresChangeSource } from '../src/adapters/postgres';
import { createInMemoryClusterBus } from '../src/engine/cluster';
import { defineMutation } from '../src/engine/mutation';
import { createPollingChangeSource } from '../src/engine/pollingSource';
import { defineSchedule } from '../src/engine/schedule';
import { createSyncEngine } from '../src/engine/syncEngine';
import { createSyncHealthChecks } from '../src/health';

type Task = { id: number };

/* A NOTIFY channel in memory: what is sent reaches every listener, unless
 * the connection was cut. */
const channelHub = () => {
	const listeners = new Set<(payload: string) => void>();
	const hub = {
		cut: false,
		listen: async (
			_channel: string,
			onNotify: (payload: string) => void
		) => {
			listeners.add(onNotify);
			return () => {
				listeners.delete(onNotify);
			};
		},
		notify: async (_channel: string, payload: string) => {
			if (hub.cut) return;
			queueMicrotask(() => {
				for (const listener of listeners) listener(payload);
			});
		}
	};
	return hub;
};

const engineWith = (options: Parameters<typeof createSyncEngine>[0] = {}) => {
	const engine = createSyncEngine({ ...options, syntheticCluster: true });
	const store = new Map<number, Task>();
	engine.registerReader('tasks', { all: () => [...store.values()] });
	engine.registerWriter<Task>('tasks', {
		delete: (row) => void store.delete(row.id),
		insert: (row) => {
			store.set(row.id, row);
			return row;
		},
		update: (row) => {
			store.set(row.id, row);
			return row;
		}
	});
	return engine;
};

const run = async (
	checks: ReturnType<typeof createSyncHealthChecks>,
	name: string
) => {
	const check = checks.find((entry) => entry.name === name);
	if (!check) throw new Error(`no ${name}`);
	return check.check();
};

describe('sync_feed', () => {
	test('no change source is healthy: changes come from the app’s own writes', async () => {
		const checks = createSyncHealthChecks(engineWith(), { graceMs: 0 });
		expect(await run(checks, 'sync_feed')).toMatchObject({
			status: 'pass'
		});
	});

	test('a Postgres source proves its LISTEN with a heartbeat that is never a change', async () => {
		const engine = engineWith();
		const hub = channelHub();
		await engine.connectSource(
			postgresChangeSource({ listen: hub.listen, notify: hub.notify })
		);
		const checks = createSyncHealthChecks(engine, {
			graceMs: 0,
			probeEveryMs: 0
		});
		const healthy = await run(checks, 'sync_feed');
		expect(healthy.status).toBe('pass');
		expect(healthy.message).toContain('heartbeat came back');
		expect(engine.metrics().source.changesReceived).toBe(0);
		expect(engine.metrics().version).toBe(0);

		// The connection drops without anyone calling stop: quiet looks the
		// same, but the heartbeat does not come back.
		hub.cut = true;
		const checksShort = createSyncHealthChecks(engine, {
			graceMs: 0,
			probeEveryMs: 0,
			probeTimeoutMs: 30
		});
		const broken = await run(checksShort, 'sync_feed');
		expect(broken.status).toBe('fail');
		expect(broken.message).toBe(
			'postgres:absolute_sync: heartbeat failed: it doesn’t answer in time'
		);
		expect(engine.metrics().source.sources[0]?.lastError).toBe(
			'timed out: the heartbeat NOTIFY did not come back on LISTEN'
		);
	});

	test('a fresh process is given its grace, and says what it would be', async () => {
		const engine = engineWith();
		const hub = channelHub();
		hub.cut = true;
		await engine.connectSource(
			postgresChangeSource({ listen: hub.listen, notify: hub.notify })
		);
		const checks = createSyncHealthChecks(engine, {
			graceMs: 60_000,
			probeEveryMs: 0,
			probeTimeoutMs: 20
		});
		const early = await run(checks, 'sync_feed');
		expect(early.status).toBe('pass');
		expect(early.message).toStartWith('starting:');
		expect(early.observed).toMatchObject({ wouldBe: 'fail' });
	});

	test('a source without a way to test it says so instead of guessing from silence', async () => {
		const engine = engineWith();
		await engine.connectSource(
			postgresChangeSource({ listen: channelHub().listen })
		);
		const result = await run(
			createSyncHealthChecks(engine, { graceMs: 0 }),
			'sync_feed'
		);
		expect(result.status).toBe('pass');
		expect(result.message).toBe(
			'connected; not testable end to end: postgres:absolute_sync'
		);
	});

	test('a polling source that keeps failing is not receiving', async () => {
		const engine = engineWith();
		let failing = false;
		await engine.connectSource(
			createPollingChangeSource({
				checkpoint: await checkpoint(),
				intervalMs: 5,
				onError: () => {},
				poll: () => {
					if (failing) throw new Error('database unreachable');
					return [];
				}
			})
		);
		const checks = createSyncHealthChecks(engine, {
			graceMs: 0,
			probeEveryMs: 0,
			probeTimeoutMs: 200
		});
		expect((await run(checks, 'sync_feed')).status).toBe('pass');
		failing = true;
		await Bun.sleep(40);
		const broken = await run(checks, 'sync_feed');
		expect(broken.status).toBe('fail');
		expect(broken.message).toBe(
			// The driver's text can name a host or user: the public message
			// says only what kind of failure it is.
			'polling is not receiving'
		);
	});
});

describe('writes', () => {
	test('failure share over the window warns and fails, only with enough attempts', async () => {
		const engine = engineWith();
		engine.registerMutation(
			defineMutation<{ id: number }>({
				handler: (args, _ctx, actions) =>
					void actions.insert('tasks', args),
				name: 'add'
			})
		);
		engine.registerMutation(
			defineMutation({
				handler: () => {
					throw new Error('nope');
				},
				name: 'broken'
			})
		);
		let clock = 0;
		const checks = createSyncHealthChecks(engine, { now: () => clock });
		expect(await run(checks, 'sync_writes')).toMatchObject({
			status: 'pass'
		});
		for (let id = 1; id <= 9; id += 1)
			await engine.runMutation('add', { id }, {});
		await engine.runMutation('broken', undefined, {}).catch(() => {});
		clock = 1_000;
		expect(await run(checks, 'sync_writes')).toMatchObject({
			message: '1 of 10 writes failed (10%)',
			status: 'warn'
		});
		for (let attempt = 0; attempt < 4; attempt += 1)
			await engine.runMutation('broken', undefined, {}).catch(() => {});
		clock = 2_000;
		expect((await run(checks, 'sync_writes')).status).toBe('fail');
		// Outside the window, old failures no longer count.
		clock = 2_000 + 6 * 60_000;
		expect(await run(checks, 'sync_writes')).toMatchObject({
			status: 'pass'
		});
	});

	test('a fence warns at once and fails when it is left in place', async () => {
		const engine = engineWith();
		let clock = 0;
		const checks = createSyncHealthChecks(engine, {
			fenceFailAfterMs: 600_000,
			now: () => clock
		});
		expect((await run(checks, 'sync_fence')).status).toBe('pass');
		const handle = engine.fence({ reason: 'moving tasks' });
		expect(await run(checks, 'sync_fence')).toMatchObject({
			status: 'warn'
		});
		expect((await run(checks, 'sync_writes')).message).toBe(
			'writes are paused by a migration fence: moving tasks'
		);
		clock = 600_000;
		expect((await run(checks, 'sync_fence')).status).toBe('fail');
		handle.lift();
		expect((await run(checks, 'sync_fence')).status).toBe('pass');
	});

	test('the write queue is graded against its limit', async () => {
		const engine = engineWith({
			mutationConcurrency: 1,
			mutationQueueLimit: 4
		});
		let release: () => void = () => {};
		const gate = new Promise<void>((resolve) => {
			release = resolve;
		});
		engine.registerMutation(
			defineMutation({ handler: async () => gate, name: 'slow' })
		);
		const pending = [0, 1, 2, 3].map(() =>
			engine.runMutation('slow', undefined, {})
		);
		await Bun.sleep(5);
		const checks = createSyncHealthChecks(engine);
		expect(await run(checks, 'sync_write_queue')).toMatchObject({
			message: '3 of 4 write slots waiting (75%)',
			status: 'warn'
		});
		release();
		await Promise.all(pending);
		expect((await run(checks, 'sync_write_queue')).status).toBe('pass');
	});
});

describe('resume window and schedules', () => {
	test('a change log that turns over faster than a reconnect warns', async () => {
		const engine = engineWith({ changeLogSize: 3 });
		const checks = createSyncHealthChecks(engine, {
			resumeWindowMs: 60_000
		});
		expect((await run(checks, 'sync_resume_window')).status).toBe('pass');
		for (let id = 1; id <= 4; id += 1)
			await engine.applyChange('tasks', { op: 'insert', row: { id } });
		const result = await run(checks, 'sync_resume_window');
		expect(result.status).toBe('warn');
		expect(result.message).toContain(
			'a client offline longer reloads everything'
		);
	});

	test('failing scheduled runs are counted over the window', async () => {
		const engine = engineWith();
		engine.registerSchedule(
			defineSchedule({
				name: 'digest',
				pattern: '* * * * *',
				run: () => {
					throw new Error('no mail');
				}
			})
		);
		const checks = createSyncHealthChecks(engine);
		expect((await run(checks, 'sync_schedules')).status).toBe('pass');
		for (let attempt = 0; attempt < 3; attempt += 1)
			await engine.runSchedule('digest').catch(() => {});
		expect(await run(checks, 'sync_schedules')).toMatchObject({
			message: '3 of 3 scheduled runs failed: digest',
			status: 'fail'
		});
	});
});

describe('cluster and description', () => {
	test('the cluster check proves expected peers answer', async () => {
		const bus = createInMemoryClusterBus();
		const a = engineWith({ instanceId: 'a', respondToClusterProbes: true });
		const b = engineWith({ instanceId: 'b', respondToClusterProbes: true });
		await a.connectCluster(bus);
		await b.connectCluster(bus);
		const checks = createSyncHealthChecks(a, {
			cluster: { everyMs: 0, expectedPeers: () => ['b'], timeoutMs: 30 },
			graceMs: 0
		});
		expect(await run(checks, 'sync_cluster')).toMatchObject({
			message: '1 of 1 peers answered',
			status: 'pass'
		});
		const lonely = createSyncHealthChecks(a, {
			cluster: {
				everyMs: 0,
				expectedPeers: () => ['b', 'c'],
				timeoutMs: 30
			},
			graceMs: 0
		});
		expect((await run(lonely, 'sync_cluster')).status).toBe('fail');
	});

	test('every check is described and runs under @absolutejs/health', async () => {
		const engine = engineWith();
		const checker = createHealthChecker({
			checks: createSyncHealthChecks(engine, { group: 'App' })
		});
		const listed = checker.describe().checks;
		expect(listed.map((check) => check.name)).toEqual([
			'sync_feed',
			'sync_writes',
			'sync_fence',
			'sync_write_queue',
			'sync_resume_window',
			'sync_subscriptions',
			'sync_schedules',
			'sync_bus',
			'sync_refetch',
			'sync_source_reads',
			'sync_pack_stores',
			'sync_pack_delivery',
			'sync_crdt'
		]);
		expect(
			listed.every(
				(check) =>
					/^sync_[a-z_]+$/.test(check.name) &&
					check.source === '@absolutejs/sync'
			)
		).toBe(true);
		expect(
			listed
				.filter((check) => check.audience === 'public')
				.map((check) => [check.title, check.group])
		).toEqual([['Live updates', 'App']]);
		expect((await checker.run('readiness')).status).toBe('pass');
	});
});
