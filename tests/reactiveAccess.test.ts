import { test, expect } from 'bun:test';
import { createSyncEngine, defineReactiveQuery } from '../src/engine';
import {
	createSyncConnection,
	type ServerFrame
} from '../src/engine/connection';
type Row = { id: number; data: { n: number } };
const base = {
	collection: 'count',
	params: undefined,
	onDiff: () => {},
	ctx: {}
};
const change = { op: 'insert' as const, row: { id: 2 } };
function fixture(shared = false, ms = 30000) {
	const e = createSyncEngine({ reactiveRecheckMs: ms });
	const values = new WeakMap<object, number>(),
		blocked = new WeakSet<object>();
	let revision = 'a',
		runs = 0;
	let pause = async () => {};
	e.registerReader('t', { all: () => [] });
	e.registerReactive(
		defineReactiveQuery<Row>({
			name: 'count',
			key: (r) => r.id,
			authorize: (_, ctx) => !blocked.has(ctx),
			accessScope: () => ({
				scope: 'trusted',
				permissionRevision: revision,
				share: shared
			}),
			run: async ({ db, ctx }) => {
				runs++;
				await db.all('t');
				const n = values.get(ctx) ?? 0;
				await pause();
				return [{ id: 1, data: { n } }];
			}
		})
	);
	return {
		e,
		blocked,
		values,
		runs: () => runs,
		rotate: () => (revision = 'b'),
		delay: () => {
			const start = Promise.withResolvers<void>(),
				finish = Promise.withResolvers<void>();
			pause = async () => {
				pause = async () => {};
				start.resolve();
				await finish.promise;
			};
			return { ready: start.promise, release: () => finish.resolve() };
		}
	};
}
test('opaque contexts are private and shared rows are detached', async () => {
	for (const share of [false, true]) {
		const f = fixture(share),
			a = {},
			b = {};
		f.values.set(a, 1);
		f.values.set(b, share ? 1 : 2);
		const one = await f.e.subscribe<Row>({ ...base, ctx: a });
		one.initial[0]!.data.n = 99;
		const two = await f.e.subscribe<Row>({ ...base, ctx: b });
		expect(two.initial[0]!.data.n).toBe(share ? 1 : 2);
		expect(f.runs()).toBe(share ? 1 : 2);
		f.e.invalidateReactivePermissions();
	}
});
test('a revoked peer is cleared independently and cannot resume', async () => {
	const f = fixture(true),
		a = {},
		b = {},
		seen: number[] = [];
	await f.e.subscribe<Row>({
		...base,
		ctx: a,
		onDiff: (d) => seen.push(d.removed.length)
	});
	await f.e.subscribe({ ...base, ctx: b });
	f.blocked.add(a);
	await f.e.applyChange('t', change);
	f.blocked.delete(a);
	await f.e.applyChange('t', change);
	expect(seen).toEqual([1]);
	expect(f.e.metrics().subscriptions.total).toBe(1);
	f.e.invalidateReactivePermissions();
});
test('commit during hydration and overlapping reruns cannot poison shared cache', async () => {
	const f = fixture(true),
		first = f.delay(),
		seen: number[] = [];
	const pending = f.e.subscribe<Row>({
		...base,
		onDiff: (d) => seen.push(d.changed[0]!.data.n)
	});
	await first.ready;
	f.values.set(base.ctx, 1);
	await f.e.applyChange('t', change);
	first.release();
	expect((await pending).initial[0]!.data.n).toBe(1);
	const slow = f.delay();
	f.values.set(base.ctx, 2);
	const old = f.e.applyChange('t', change);
	await slow.ready;
	f.values.set(base.ctx, 3);
	await f.e.applyChange('t', change);
	slow.release();
	await old;
	expect(seen).toEqual([3]);
	expect((await f.e.subscribe<Row>(base)).initial[0]!.data.n).toBe(3);
	f.e.invalidateReactivePermissions();
});
test('revocation during compute and invalidation during subscribe', async () => {
	const f = fixture(),
		d = f.delay();
	const sub = f.e.subscribe(base);
	await d.ready;
	f.e.invalidateReactivePermissions();
	d.release();
	await expect(sub).rejects.toThrow();
	const seen: number[] = [];
	await f.e.subscribe({
		...base,
		onDiff: (r) => seen.push(r.removed.length)
	});
	const slow = f.delay();
	const old = f.e.applyChange('t', change);
	await slow.ready;
	f.rotate();
	slow.release();
	await old;
	expect(seen).toEqual([1]);
});
test('idle revision change clears the wire snapshot and frees connection slot', async () => {
	const f = fixture(true, 20),
		sent: ServerFrame[] = [];
	const c = createSyncConnection({
		engine: f.e,
		ctx: {},
		send: (x) => {
			sent.push(x);
		}
	});
	const req = { type: 'subscribe', id: '1', collection: 'count' };
	await c.handle(req);
	f.rotate();
	for (let i = 0; i < 30 && c.stats().subscriptionCount; i++)
		await Bun.sleep(10);
	expect(c.stats().subscriptionCount).toBe(0);
	expect(sent[1]).toMatchObject({ type: 'snapshot', rows: [] });
	await c.handle(req);
	expect(c.stats().subscriptionCount).toBe(1);
	c.close();
});
test('invalid limits and ambiguous parameters fail closed', async () => {
	expect(() => createSyncEngine({ reactiveCache: { max: -1 } })).toThrow();
	expect(() => createSyncEngine({ reactiveRecheckMs: Infinity })).toThrow();
	await expect(
		fixture(true).e.subscribe({ ...base, params: { id: undefined } })
	).rejects.toThrow();
});
