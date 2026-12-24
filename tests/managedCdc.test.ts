import { test, expect } from 'bun:test';
import {
	createCdcHandler,
	createJournalConsumer,
	createSyncEngine,
	createInMemoryClusterBus,
	createSyntheticCheckpointStore,
	createTableRevisionSource,
	syncCdc,
	type ChangeJournal,
	type JournalBatch
} from '../src/engine';
import { scope, baseline } from './checkpointFixture';
const fixture = () => {
	const batches: JournalBatch[] = [];
	const journal: ChangeJournal = {
		tenant: 't',
		stream: 'target',
		durable: true,
		append: async (_, b) => batches.push(b),
		bounds: async () => ({ head: batches.length, floor: 0 }),
		next: async (i) =>
			batches[i] ? { ...batches[i]!, sequence: i + 1 } : null
	};
	const store = {
		...createSyntheticCheckpointStore({ synthetic: true }),
		durable: true
	};
	const permissions = {
		authorize: () => true,
		verifyReview: async () => true,
		store
	};
	return { journal, permissions };
};
test('SSE wakes without rows and rechecks permission, POST binds exact batch and acknowledgement', async () => {
	const { journal, permissions } = fixture();
	const feed = createJournalConsumer(journal, {
		...permissions,
		consumer: 'c',
		account: 'a',
		configuration: '1'
	});
	await feed.review(baseline);
	await journal.append(null, {
		changes: [1, 2].map((id) => ({
			table: 'private',
			change: { op: 'insert', row: { id } }
		})),
		invalidations: []
	});
	let allowed = true;
	const handler = createCdcHandler({
		resolve: async () => feed,
		recheck: async () => allowed,
		intervalMs: 100
	});
	const url = 'https://example.org/cdc';
	const post = (op: string, id = '', n = '') =>
		handler(
			new Request(url, {
				method: 'POST',
				headers: {
					'x-sync-operation': op,
					'x-sync-attempt': id,
					'x-sync-sequence': n
				}
			})
		);
	const reader = (await handler(new Request(url))).body!.getReader();
	expect(new TextDecoder().decode((await reader.read()).value)).toBe(
		'event: wake\ndata: {}\n\n'
	);
	allowed = false;
	expect((await reader.read()).done).toBe(true);
	expect((await post('claim')).status).toBe(403);
	allowed = true;
	const { batch, attempt } = await (await post('claim')).json();
	expect(batch.changes.length).toBe(2);
	expect((await post('claim')).status).toBe(403);
	expect((await post('ack', 'wrong', '1')).status).toBe(403);
	expect((await post('ack', attempt, '2')).status).toBe(403);
	for (let i = 0; i < 2; i++)
		expect((await post('ack', attempt, '1')).status).toBe(204);
	expect((await post('claim')).status).toBe(204);
	expect(() => syncCdc({ engine: createSyncEngine() } as never)).toThrow(
		'offline'
	);
});
test('a failed listener degrades to polling, key changes refetch, schema drift closes and blocks until reviewed recovery', async () => {
	const { journal, permissions } = fixture();
	let revision = '1',
		schema = '1',
		id = 1,
		ended = 0;
	const read = async () => ({
		schemaRevision: schema,
		rows: [{ table: 'items', revision }]
	});
	const revisions = createTableRevisionSource({
		...permissions,
		scope,
		tables: ['items'],
		read,
		listen: async () => {
			throw Error('offline');
		}
	});
	await revisions.review({ ...baseline, accepted: await read() });
	const engine = createSyncEngine({
		journal,
		revisions,
		journalPollMs: 20,
		journalTenant: () => scope.tenant,
		sessionKey: () => 's',
		authorizeSession: () => true
	});
	engine.register({
		name: 'items',
		hydrate: () => [{ id }],
		match: () => true
	});
	const diffs: unknown[] = [];
	const sub = () =>
		engine.subscribe({
			collection: 'items',
			ctx: {},
			params: undefined,
			sessionKey: 's',
			onDiff: (d) => diffs.push(d),
			onReactiveEnd: () => ended++
		});
	const stop = await engine.connectCluster(createInMemoryClusterBus());
	const wait = async (fn: () => boolean) => {
		for (let i = 0; i < 150 && !fn(); i++) await Bun.sleep(10);
		expect(fn()).toBe(true);
	};
	try {
		expect(revisions.state().listener).toBe('degraded');
		expect((await sub()).initial).toEqual([{ id: 1 }]);
		id = 3;
		revision = '4';
		await wait(() => diffs.length === 1);
		expect(diffs).toEqual([
			{ added: [{ id: 3 }], removed: [{ id: 1 }], changed: [] }
		]);
		schema = '2';
		await wait(() => ended === 1);
		schema = '1';
		await Bun.sleep(50);
		await expect(sub()).rejects.toThrow();
	} finally {
		await stop();
	}
	const blocked = await revisions.inspect();
	expect(blocked.pending?.kind).toBe('invalid');
	await revisions.review({
		...baseline,
		expected: blocked.revision,
		action: 'exclude',
		attempt: blocked.pending!.id,
		accepted: await read()
	});
	const close = await engine.connectCluster(createInMemoryClusterBus());
	try {
		expect((await sub()).initial).toEqual([{ id: 3 }]);
	} finally {
		await close();
	}
});
test('regression, missing or duplicate tables fence the whole scan and old callbacks cannot wake a new connection', async () => {
	for (const rows of [
		[],
		[{ table: 'items', revision: '0' }],
		Array(2).fill({ table: 'items', revision: '2' })
	]) {
		const { permissions } = fixture();
		let stale = () => {},
			wakes = 0;
		let snapshot = {
			schemaRevision: '1',
			rows: [{ table: 'items', revision: '1' }]
		};
		const feed = createTableRevisionSource({
			...permissions,
			tables: ['items'],
			scope,
			read: async () => snapshot,
			listen: async (_, wake) => {
				stale = wake;
				return () => {};
			}
		});
		await feed.review({ ...baseline, accepted: snapshot });
		const conn = feed.connect(() => wakes++);
		await Bun.sleep(1);
		conn.stop();
		const prev = stale;
		const next = feed.connect(() => wakes++);
		prev();
		conn.stop();
		expect(wakes).toBe(0);
		snapshot = { ...snapshot, rows };
		await expect(
			next.reconcile(
				async () => {
					wakes++;
				},
				() => true
			)
		).rejects.toThrow();
		expect((await feed.inspect()).pending?.kind).toBe('invalid');
		expect(wakes).toBe(0);
		next.stop();
	}
});
