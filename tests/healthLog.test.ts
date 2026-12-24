import { afterEach, beforeEach, describe, expect, test } from 'bun:test';
import { defineCollection } from '../src/engine/collection';
import { createInMemoryClusterBus } from '../src/engine/cluster';
import { defineMutation } from '../src/engine/mutation';
import { createSyncEngine } from '../src/engine/syncEngine';
import {
	clearSyncHealthLog,
	createSyncHealthChecks,
	recordSyncFailure,
	syncFailure,
	syncFailureKind,
	syncHealthEvents
} from '../src/health';
import { createWriteBehindCache } from '../src/writeBehindCache';

beforeEach(() => clearSyncHealthLog());
afterEach(() => clearSyncHealthLog());

type Item = { id: number };

const check = async (
	engine: ReturnType<typeof createSyncEngine>,
	name: string
) => {
	const found = createSyncHealthChecks(engine, { graceMs: 0 }).find(
		(entry) => entry.name === name
	);
	if (!found) throw new Error(`no ${name}`);
	return found.check();
};

describe('a saved write is never written twice', () => {
	test('a re-read that fails after the commit is recorded, not retried', async () => {
		const engine = createSyncEngine({ syntheticCluster: true });
		const stored: Item[] = [];
		let reads = 0;
		engine.register(
			defineCollection<Item>({
				name: 'items',
				// No `match`: every change re-reads, and the second read fails
				// (a database outage right after the write committed).
				hydrate: () => {
					reads += 1;
					if (reads > 1)
						throw Object.assign(new Error('connection reset'), {
							code: 'ECONNRESET'
						});
					return [...stored];
				}
			})
		);
		engine.registerWriter<Item>('items', {
			delete: () => undefined,
			insert: (row) => {
				stored.push(row);
				return row;
			},
			update: (row) => row
		});
		let attempts = 0;
		engine.registerMutation(
			defineMutation({
				handler: async (_args: undefined, _ctx, actions) => {
					attempts += 1;
					await actions.insert('items', { id: attempts });
					return 'saved';
				},
				name: 'add',
				// Retry anything: before the fix, the failed re-read retried
				// the whole handler after its write had committed.
				retry: {
					backoff: () => 0,
					isRetryable: () => true,
					maxAttempts: 3
				}
			})
		);
		await engine.subscribe({
			collection: 'items',
			ctx: {},
			onDiff: () => undefined,
			params: undefined
		});

		expect(await engine.runMutation('add', undefined, {})).toBe('saved');
		expect(attempts).toBe(1);
		expect(stored).toHaveLength(1);
		expect(syncHealthEvents('refetch')).toMatchObject([
			{ key: 'mutation:add', kind: 'down', ok: false }
		]);
	});
});

describe('cluster bus', () => {
	test('a publish that fails is recorded instead of escaping as an unhandled rejection', async () => {
		const engine = createSyncEngine({ syntheticCluster: true });
		engine.register(
			defineCollection<Item>({ hydrate: () => [], name: 'items' })
		);
		const bus = createInMemoryClusterBus();
		const refusing = {
			...bus,
			publish: async () => {
				throw new Error('WRONGPASS invalid username-password pair');
			}
		};
		await engine.connectCluster(refusing);
		await engine.applyChange<Item>('items', {
			op: 'insert',
			row: { id: 1 }
		});
		await Bun.sleep(5);
		expect(syncHealthEvents('bus')).toMatchObject([
			{ key: 'publish', kind: 'credentials', ok: false }
		]);
		const result = await check(engine, 'sync_bus');
		expect(result.status).toBe('fail');
		expect(result.message).toBe(
			'The cluster bus failed: it refuses the app’s credentials (publish)'
		);
	});
});

describe('classification', () => {
	test('a hint, SQLSTATE, Redis and gRPC errors each say their kind', () => {
		expect(syncFailureKind(syncFailure('invalid'))).toBe('invalid');
		expect(
			syncFailureKind(new Error('wrap', { cause: { errno: '42P01' } }))
		).toBe('schema');
		expect(syncFailureKind(new Error('OOM command not allowed'))).toBe(
			'full'
		);
		expect(
			syncFailureKind({
				code: 16,
				details: 'Request had invalid credentials'
			})
		).toBe('credentials');
		expect(syncFailureKind({ code: 14, details: 'unavailable' })).toBe(
			'down'
		);
	});
});

describe('log checks', () => {
	test('each part is judged by itself and the public sees no driver text', async () => {
		const engine = createSyncEngine({ syntheticCluster: true });
		for (let index = 0; index < 3; index += 1)
			recordSyncFailure(
				'send',
				'digest.send',
				Object.assign(
					new Error('Unauthorized for key sk_live_secret'),
					{
						status: 401
					}
				)
			);
		const result = await check(engine, 'sync_pack_delivery');
		expect(result.status).toBe('fail');
		expect(JSON.stringify(result)).not.toContain('sk_live');
		expect(result.message).toBe(
			'Sending failed: it refuses the app’s credentials (digest.send)'
		);
		expect((await check(engine, 'sync_crdt')).message).toBe(
			'nothing recorded yet'
		);
	});
});

describe('write-behind cache', () => {
	test('a failed persist is recorded and retried without another set', async () => {
		let failing = true;
		const persisted: number[] = [];
		const cache = createWriteBehindCache<string, number>({
			debounceMs: 2,
			load: () => undefined,
			name: 'sessions',
			persist: (_key, value) => {
				if (failing)
					throw Object.assign(new Error('down'), { code: '08006' });
				persisted.push(value);
			}
		});
		cache.set('a', 1);
		await Bun.sleep(10);
		expect(syncHealthEvents('store')[0]).toMatchObject({
			key: 'write-behind:sessions.persist',
			kind: 'down'
		});
		failing = false;
		await Bun.sleep(40);
		expect(persisted).toEqual([1]);
	});
});

describe('watchSyncStore', () => {
	test('records the store, its reader and its writer under one name, once', async () => {
		const { watchSyncStore, clearSyncHealthLog, syncHealthEvents } =
			await import('../src/healthLog');
		clearSyncHealthLog();
		const rows = new Map<string, { id: string }>();
		const store = {
			getById: (id: string) => rows.get(id),
			limit: 5,
			reader: { all: () => [...rows.values()] },
			writer: {
				insert: async (row: { id: string }) => {
					if (row.id === 'full')
						throw Object.assign(new Error('disk full'), {
							code: '53100'
						});
					rows.set(row.id, row);
					return row;
				}
			}
		};
		const watched = watchSyncStore(
			'store',
			'comments',
			watchSyncStore('store', 'comments', store)
		);
		await watched.writer.insert({ id: 'a' });
		await expect(watched.writer.insert({ id: 'full' })).rejects.toThrow();
		expect(watched.reader.all()).toHaveLength(1);
		expect(watched.getById('a')).toEqual({ id: 'a' });
		expect(watched.limit).toBe(5);
		const seen = syncHealthEvents('store').map(
			(event) => `${event.key}:${event.ok ? 'ok' : event.kind}`
		);
		expect(seen).toEqual([
			'comments.writer.insert:ok',
			'comments.writer.insert:full',
			'comments.reader.all:ok',
			'comments.getById:ok'
		]);
		clearSyncHealthLog();
	});
});
