import { test, expect } from 'bun:test';
import {
	createSyncEngine,
	defineCollection,
	defineMutation,
	createSyncConnection,
	hydrateRoute,
	mutateRoute,
	headlessSyncRoute,
	createPresenceHub,
	type ServerFrame
} from '../src/engine';
const subject = 'tenant/user/account/r1/session';
const wrap = (frame: unknown) => ({
	type: 'managed',
	sessionKey: subject,
	frame
});
const setup = () => {
	const access = { read: true, session: subject, hang: false };
	const engine = createSyncEngine({
		reactiveRecheckMs: 30,
		sessionKey: () => access.session,
		authorizeSession: async () =>
			access.hang ? new Promise<boolean>(() => {}) : true
	});
	const items = defineCollection({
		name: 'items',
		hydrate: () => [{ id: 1 }],
		authorize: () => access.read,
		match: () => true
	});
	engine.register(items);
	const sent: ServerFrame[] = [];
	const conn = createSyncConnection({
		ctx: {},
		engine,
		send: (f) => {
			sent.push(f);
		},
		presence: createPresenceHub()
	});
	return { access, engine, items, sent, conn };
};
const subscribe = wrap({ type: 'subscribe', collection: 'items', id: 'c' });
for (const event of [
	'revoke',
	'invalidate',
	'timeout',
	'session',
	'collection'
]) {
	test('managed connection clears subscriptions on ' + event, async () => {
		const { engine, conn, access, sent } = setup();
		await conn.handle(subscribe);
		await Bun.sleep(8);
		expect(sent[0]?.type).toBe('snapshot');
		if (event === 'invalidate') engine.invalidateSession(subject);
		if (event === 'session') access.session = 'new';
		if (event === 'timeout') access.hang = true;
		if (event === 'collection')
			engine.invalidateReactivePermissions('items');
		if (event === 'revoke') {
			access.read = false;
			await engine.applyChange('items', { op: 'insert', row: { id: 2 } });
		}
		if (event === 'timeout' || event === 'session') await Bun.sleep(120);
		expect(conn.stats().subscriptionCount).toBe(0);
		expect(sent.map((f) => f.type)).toEqual(['snapshot', 'error']);
		conn.close();
	});
}
test('managed routes and presence require a binding and transactional writes', async () => {
	const { engine, items, conn } = setup();
	const request = { body: {}, query: {} };
	await expect(hydrateRoute(engine, items)(request)).rejects.toThrow();
	expect(
		await hydrateRoute(
			engine,
			items,
			() => ({}),
			() => subject
		)(request)
	).toHaveLength(1);
	const mutation = defineMutation({ name: 'change', handler: () => 1 });
	engine.registerMutation(mutation);
	await expect(mutateRoute(engine, mutation)(request)).rejects.toThrow();
	await expect(
		mutateRoute(
			engine,
			mutation,
			() => ({}),
			() => ({ sessionKey: subject, operationId: 'm' })
		)(request)
	).rejects.toThrow();
	await expect(
		headlessSyncRoute(engine, { resolveContext: () => ({}) })({
			...request,
			body: { version: 1 }
		})
	).rejects.toThrow();
	const join = {
		type: 'presence-join',
		room: 'tenant/room',
		memberId: 'm',
		state: {}
	};
	await conn.handle(wrap(join));
	expect(conn.stats().presenceRoomCount).toBe(1);
	await conn.handle(join);
	expect(conn.stats().presenceRoomCount).toBe(0);
});
test('a session invalidated while authentication is pending cannot open', async () => {
	const { engine, conn } = setup();
	const pending = conn.handle(subscribe);
	engine.invalidateSession(subject);
	await pending;
	expect(conn.stats().subscriptionCount).toBe(0);
});
