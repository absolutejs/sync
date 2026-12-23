import { expect, test } from 'bun:test';
import { IDBFactory } from 'fake-indexeddb';
import {
	createSyncClient,
	createMemorySyncLocalStore,
	createIndexedDbSyncLocalStore,
	openSyncSession,
	quarantineSyncNamespace,
	reviewSyncOperation,
	runHeadlessSync,
	syncSessionKey,
	createSyncCollection,
	type LocalMutationRecord,
	type SyncLocalStore,
	type SyncSession
} from '../src/client';
import { createSyncEngine } from '../src/engine/syncEngine';
import { createSyncConnection } from '../src/engine/connection';
import { defineMutation } from '../src/engine/mutation';
import { headlessSyncRoute } from '../src/engine/routes';

const identity = {
	tenant: 't',
	actor: 'a',
	account: '1',
	permissionRevision: 'r',
	sessionId: 's'
};
const namespace = 'device-s';
const opts = (store: SyncLocalStore) => ({
	store,
	namespace,
	identity,
	signal: new AbortController().signal,
	verify: () => true,
	readUntil: Date.now() + 60000
});
const open = (store = createMemorySyncLocalStore(), retry = false) =>
	openSyncSession({
		...opts(store),
		synthetic: true,
		retry: retry ? 'durable-receipts' : 'review'
	});
const row: LocalMutationRecord = {
	operationId: 'op',
	name: 'send',
	args: { n: 1 },
	attempts: 0,
	createdAt: 1,
	optimistic: [],
	inverse: []
};
const push = (store: SyncLocalStore) =>
	store.transaction(namespace, 'readwrite', (tx) => tx.putMutation(row));
const read = (store: SyncLocalStore) =>
	store.transaction(namespace, 'readonly', (tx) => tx.getMutation('op'));
const wiring = (session: SyncSession) => ({
	store: session.store,
	namespace,
	session
});
const run = (
	session: SyncSession,
	fetch: Parameters<typeof runHeadlessSync>[0]['fetch']
) =>
	runHeadlessSync({
		...wiring(session),
		endpoint: 'https://offline.invalid',
		fetch
	});
const response = (session: SyncSession) => ({
	ok: true,
	status: 200,
	json: async () => ({
		version: 2,
		sessionKey: session.key,
		mutations: [{ operationId: 'op', status: 'ack' }],
		pulls: []
	})
});
const wait = async (fn: () => boolean) => {
	for (let i = 0; i < 100 && !fn(); i++) await Bun.sleep(3);
	expect(fn()).toBe(true);
};
test('require verification, bounded leases, explicit fixture and protected transactions', async () => {
	const store = createMemorySyncLocalStore();
	await expect(openSyncSession(opts(store))).rejects.toThrow();
	await expect(
		openSyncSession({
			...opts(store),
			synthetic: true,
			verify: () => false
		})
	).rejects.toThrow();
	await expect(
		openSyncSession({
			...opts(store),
			synthetic: true,
			readUntil: Date.now() + 90000000
		})
	).rejects.toThrow();
	await expect(
		runHeadlessSync({ store, namespace, endpoint: 'offline' })
	).rejects.toThrow();
	expect(() =>
		createSyncClient({ url: 'offline', durable: { namespace, store } })
	).toThrow();
	expect(() =>
		createSyncCollection({
			url: 'offline',
			collection: 'a',
			cache: { load: async () => undefined, save: async () => {} }
		})
	).toThrow();
});
test('reviewed legacy cutover erases snapshots and quarantines protected operations once', async () => {
	const store = createIndexedDbSyncLocalStore({
		indexedDB: new IDBFactory(),
		protection: {
			prepare: async () => ({
				id: 'offline-fixture',
				seal: (x) => btoa(x),
				open: (x) => atob(x)
			})
		}
	});
	await push(store);
	await store.transaction(namespace, 'readwrite', (tx) =>
		tx.putCollection('a', { version: 0, rows: [{ id: 1 }] })
	);
	await expect(openSyncSession(opts(store))).rejects.toThrow();
	await expect(
		quarantineSyncNamespace({ store, namespace })
	).rejects.toThrow();
	const evidence = { operator: 'op', reason: 'cutover', evidence: 'audit1' };
	await quarantineSyncNamespace({
		store,
		namespace,
		review: { ...evidence, stopped: true }
	});
	expect(
		await store.transaction(namespace, 'readonly', (tx) =>
			tx.listCollections()
		)
	).toEqual([]);
	expect((await read(store))?.held).toBe(true);
	const review = {
		...evidence,
		store,
		namespace,
		operationId: 'op',
		outcome: 'no-effect' as const,
		verify: async () => true
	};
	await expect(
		reviewSyncOperation({ ...review, verify: async () => false })
	).rejects.toThrow();
	await reviewSyncOperation(review);
	await expect(reviewSyncOperation(review)).rejects.toThrow();
	await expect(openSyncSession(opts(store))).rejects.toThrow();
	const s = await openSyncSession({
		...opts(store),
		namespace: 'new',
		identity: { ...identity, sessionId: 'new' }
	});
	s.close();
});
for (const backend of ['memory', 'idb'])
	test(
		backend + ' concurrent background workers take one claim',
		async () => {
			const store =
				backend === 'memory'
					? createMemorySyncLocalStore()
					: createIndexedDbSyncLocalStore({
							indexedDB: new IDBFactory()
						});
			const a = await open(store),
				b = await open(store);
			await push(a.store);
			let calls = 0;
			const started = Promise.withResolvers<void>(),
				end = Promise.withResolvers<void>();
			const send = async () => {
				calls++;
				started.resolve();
				await end.promise;
				return response(a);
			};
			const first = run(a, send);
			await started.promise;
			await run(b, send);
			end.resolve();
			expect((await first).acknowledged).toBe(1);
			expect(calls).toBe(1);
			expect(await read(store)).toBeUndefined();
			a.close();
			b.close();
		}
	);
test('lost reply stays held unless durable retry was approved for this exact attempt', async () => {
	for (const retry of [false, true]) {
		const s = await open(createMemorySyncLocalStore(), retry);
		await push(s.store);
		let calls = 0;
		await expect(
			run(s, async () => {
				calls++;
				throw Error('lost');
			})
		).rejects.toThrow();
		const item = (await read(s.store))!;
		expect(!!item.held).toBe(!retry);
		await s.store.transaction(namespace, 'readwrite', (tx) =>
			tx.putMutation({
				...item,
				nextAttemptAt: 0,
				claim: { ...item.claim!, until: 0 }
			})
		);
		await run(s, async (_, init) => {
			calls++;
			expect(JSON.parse(init.body).mutations[0]).toMatchObject({
				operationId: 'op',
				args: { n: 1 }
			});
			return response(s);
		});
		expect(calls).toBe(retry ? 2 : 1);
		s.close();
	}
});
test('logout during first pull blocks late cache creation even in a second session', async () => {
	const store = createMemorySyncLocalStore(),
		a = await open(store),
		b = await open(store);
	const pending = runHeadlessSync({
		...wiring(b),
		endpoint: 'offline',
		collections: [{ collection: 't', localKey: 't' }],
		fetch: async () => {
			await a.logout();
			return {
				ok: true,
				status: 200,
				json: async () => ({
					version: 2,
					sessionKey: b.key,
					pulls: [
						{
							type: 'snapshot',
							id: '0',
							version: 1,
							cursor: '1',
							rows: [{ id: 7 }]
						}
					],
					mutations: []
				})
			};
		}
	});
	await expect(pending).rejects.toThrow();
	expect(
		await store.transaction(namespace, 'readonly', (tx) =>
			tx.listCollections()
		)
	).toEqual([]);
	b.close();
});
test('session mismatch blocks HTTP and socket dispatch, receipt scope is independently checked', async () => {
	let sent = 0,
		key = syncSessionKey(identity),
		scope = key;
	const e = createSyncEngine({
		sessionKey: () => key,
		authorizeSession: () => true,
		durableMutations: {
			fence: async () => true,
			scope: () => scope,
			run: async (_, apply) => ({
				result: await apply({}),
				replayed: false
			})
		}
	});
	e.registerMutation(defineMutation({ name: 'send', handler: () => ++sent }));
	const conn = createSyncConnection({ engine: e, ctx: {}, send: () => {} });
	const route = headlessSyncRoute(e, { resolveContext: () => ({}) });
	const body = { version: 2, sessionKey: key, mutations: [row], pulls: [] };
	const request = () => route({ body, query: {} });
	key = 'other';
	await expect(request()).rejects.toThrow();
	await conn.handle({
		type: 'managed',
		sessionKey: body.sessionKey,
		frame: { type: 'mutate', mutationId: 1, ...row }
	});
	expect(sent).toBe(0);
	key = body.sessionKey;
	scope = 'wrong';
	expect((await request()).mutations[0]?.status).toBe('reject');
	expect(sent).toBe(0);
	scope = key;
	expect((await request()).mutations[0]?.status).toBe('ack');
	expect(sent).toBe(1);
});
class Socket {
	static sockets: Socket[] = [];
	sent: string[] = [];
	onopen = () => {};
	onclose = () => {};
	onmessage = (_: { data: string }) => {};
	constructor() {
		Socket.sockets.push(this);
	}
	send(data: string) {
		this.sent.push(data);
	}
	close() {
		this.onclose();
	}
}
test('deleted operations cannot send, old sockets cannot update and closing clears handles', async () => {
	const store = createMemorySyncLocalStore(),
		s = await open(store);
	await push(s.store);
	const client = createSyncClient({
		durable: wiring(s),
		url: 'offline',
		webSocketImpl: Socket as never
	});
	const h = client.collection({ collection: 't' });
	await wait(() => Socket.sockets.length > 0);
	const old = Socket.sockets.at(-1)!;
	await s.store.transaction(namespace, 'readwrite', (tx) =>
		tx.deleteMutation('op')
	);
	old.onopen();
	await wait(() => old.sent.length > 0);
	const show = (n: number) =>
		old.onmessage({
			data: JSON.stringify({
				sessionKey: s.key,
				type: 'snapshot',
				id: 'c0',
				rows: [{ id: n }]
			})
		});
	show(1);
	await wait(() => h.get().data.length === 1);
	expect(old.sent.some((x) => x.includes('mutate'))).toBe(false);
	client.reconnect();
	show(2);
	await Bun.sleep(10);
	expect(h.get().data).toEqual([{ id: 1 }]);
	await s.logout();
	expect(h.get().data).toEqual([]);
	expect(client.status().connection).toBe('closed');
});
test('managed socket round trip and verified scope', async () => {
	let sends = 0;
	const s = await open();
	const e = createSyncEngine({
		sessionKey: () => s.key,
		authorizeSession: () => true,
		durableMutations: {
			fence: async () => true,
			scope: () => s.key,
			run: async (_, apply) => ({
				result: await apply({}),
				replayed: false
			})
		}
	});
	e.registerMutation(
		defineMutation({ name: 'send', handler: () => ++sends })
	);
	e.register({ name: 'x', hydrate: () => [], match: () => true });
	class Wired extends Socket {
		c = createSyncConnection({
			engine: e,
			ctx: {},
			send: (frame) => this.onmessage({ data: JSON.stringify(frame) })
		});
		override send(data: string) {
			void this.c.handle(data);
		}
	}
	const c = createSyncClient({
		url: 'offline',
		webSocketImpl: Wired as never,
		durable: wiring(s)
	});
	const h = c.collection({ collection: 'x' });
	await wait(() => Socket.sockets.at(-1) instanceof Wired);
	Socket.sockets.at(-1)!.onopen();
	expect(await h.mutate<number>({ name: 'send', args: {} })).toBe(1);
	expect(sends).toBe(1);
	s.close();
});

test('changing a protected retry forces review even with durable receipts', async () => {
	const s = await open(createMemorySyncLocalStore(), true);
	await push(s.store);
	await expect(
		run(s, async () => {
			throw Error('lost');
		})
	).rejects.toThrow();
	const item = (await read(s.store))!;
	await s.store.transaction(namespace, 'readwrite', (tx) =>
		tx.putMutation({
			...item,
			args: { n: 2 },
			nextAttemptAt: 0,
			claim: { ...item.claim!, until: 0 }
		})
	);
	let sent = false;
	await run(s, async () => {
		sent = true;
		return response(s);
	});
	expect(sent).toBe(false);
	expect((await read(s.store))?.held).toBe(true);
	s.close();
});
test('offline lease expiry clears a cached handle', async () => {
	const s = await openSyncSession({
		...opts(createMemorySyncLocalStore()),
		synthetic: true,
		readUntil: Date.now() + 150
	});
	await s.store.transaction(namespace, 'readwrite', (tx) =>
		tx.putCollection('a', {
			collection: 'a',
			rows: [{ id: 1 }],
			version: 1
		})
	);
	const c = createSyncClient({
		url: 'offline',
		durable: wiring(s),
		webSocketImpl: Socket as never
	});
	const h = c.collection({ collection: 'a' });
	await wait(() => h.get().data.length === 1);
	await wait(() => s.signal.aborted);
	expect(h.get().data).toEqual([]);
	expect(c.status().connection).toBe('closed');
});

async function leasedClient(readUntil = Date.now() + 60000) {
	const policy: { current: boolean | 'unavailable' } = {
		current: 'unavailable'
	};
	const s = await openSyncSession({
		...opts(createMemorySyncLocalStore()),
		synthetic: true,
		readUntil,
		verify: (_, action) => (action === 'read' ? true : policy.current)
	});
	await s.store.transaction(namespace, 'readwrite', (tx) =>
		tx.putCollection('a', {
			collection: 'a',
			version: 1,
			rows: [{ id: 1 }]
		})
	);
	const start = Socket.sockets.length;
	const client = createSyncClient({
		url: 'offline',
		durable: wiring(s),
		webSocketImpl: Socket as never,
		reconnectMs: 10
	});
	const h = client.collection({ collection: 'a' });
	await wait(
		() =>
			h.get().data.length === 1 &&
			client.status().connection === 'offline'
	);
	expect(Socket.sockets.length).toBe(start);
	return { s, client, h, policy, start };
}
test('temporary policy outage retains leased rows only and reconnects after live approval', async () => {
	const { s, client, h, policy, start } = await leasedClient();
	try {
		await expect(h.mutate({ name: 'write', args: {} })).rejects.toThrow();
		await expect(
			run(s, async () => {
				throw Error('unexpected request');
			})
		).rejects.toThrow('policy unavailable');
		expect(
			await s.store.transaction(namespace, 'readonly', (tx) =>
				tx.listMutations()
			)
		).toHaveLength(0);
		policy.current = true;
		await wait(() => Socket.sockets.length === start + 1);
		const ws = Socket.sockets.at(-1)!;
		ws.onopen();
		await wait(() => ws.sent.length === 1);
		policy.current = 'unavailable';
		ws.onmessage({
			data: JSON.stringify({
				type: 'snapshot',
				sessionKey: s.key,
				id: 'c0',
				rows: [{ id: 2 }]
			})
		});
		await wait(() => client.status().connection === 'offline');
		expect(h.get().data).toEqual([{ id: 1 }]);
		policy.current = false;
		await wait(() => client.status().connection === 'closed');
		expect(h.get().data).toEqual([]);
		expect(Socket.sockets.length).toBe(start + 1);
	} finally {
		s.close();
	}
});
test('an outage cannot renew the offline lease or reopen an expired client', async () => {
	const { s, h, client, policy, start } = await leasedClient(
		Date.now() + 130
	);
	await wait(() => s.signal.aborted);
	policy.current = true;
	client.reconnect();
	await Bun.sleep(30);
	expect(client.status().connection).toBe('closed');
	expect(h.get().data).toEqual([]);
	expect(Socket.sockets.length).toBe(start);
});
import { openDocumentSession, createCollaborativeText } from '../src/client';
import { createTextCrdt } from '../src/crdt';
test('document removal isolates siblings and quarantines protected edits until verified fresh review', async () => {
	const store = createMemorySyncLocalStore();
	const parent = await open(store);
	const errors: Error[] = [];
	const start = async (id: string) => {
		const session = await openDocumentSession(parent, 'notes', id, 'tab');
		const count = Socket.sockets.length;
		const editor = createCollaborativeText({
			url: 'offline',
			collection: 'notes',
			id,
			session,
			field: 'body',
			webSocketImpl: Socket as never,
			onStorageError: (e) => errors.push(e)
		});
		expect(() => editor.setText('before hydration')).toThrow();
		await wait(() => Socket.sockets.length > count);
		const socket = Socket.sockets.at(-1)!;
		socket.onopen();
		await wait(() => socket.sent.length > 0);
		const send = (rows: unknown[]) =>
			socket.onmessage({
				data: JSON.stringify({
					sessionKey: session.key,
					type: 'snapshot',
					id: 'c0',
					rows
				})
			});
		const doc = createTextCrdt('server');
		doc.setText(id);
		send([{ id, generation: 'one', revision: 1, body: doc.state() }]);
		await wait(() => editor.get().ready);
		return { send, session, editor, socket };
	};
	const first = await start('a'),
		second = await start('b');
	first.editor.setText('ax');
	await wait(() => first.socket.sent.some((x) => x.includes('mutate')));
	first.send([]);
	await wait(() => first.editor.get().status === 'closed');
	expect(first.editor.get().text).toBe('');
	expect(() => first.editor.setText('late')).toThrow();
	expect(second.editor.get().text).toBe('b');
	expect(parent.valid()).toBe(true);
	await first.session.logout();
	const ns = first.session.namespace;
	const held = await store.transaction(ns, 'readonly', (tx) =>
		tx.listMutations()
	);
	expect(held).toHaveLength(1);
	expect(held[0]!.held).toBe(true);
	const review = {
		store,
		namespace: ns,
		operationId: held[0]!.operationId,
		synthetic: true as const,
		operator: 'alice',
		reason: 'lookup',
		evidence: 'verified',
		outcome: 'confirmed' as const,
		verify: async () => true
	};
	await expect(
		reviewSyncOperation({ ...review, freshSession: parent })
	).rejects.toThrow();
	const fresh = await openSyncSession({
		...opts(store),
		identity: { ...identity, sessionId: 'new' },
		namespace: 'fresh',
		synthetic: true
	});
	await reviewSyncOperation({ ...review, freshSession: fresh });
	second.editor.setText('bx');
	second.editor.close();
	await second.session.logout();
	expect(
		(
			await store.transaction(
				second.session.namespace,
				'readonly',
				(tx) => tx.listMutations()
			)
		).some((r) => r.held)
	).toBe(true);
	fresh.close();
	parent.close();
	expect(errors).toEqual([]);
});
