import { expect, test } from 'bun:test';
import { SQL } from 'bun';
import { baseline, checkpoint, scope } from './checkpointFixture';
import { createPollingChangeSource as source } from '../src/engine/pollingSource';
import {
	createPostgresCheckpointStore,
	createSyntheticCheckpointStore,
	createSyncCheckpoint,
	syncCheckpointMigration
} from '../src/engine/checkpoint';
const row = { seq: 1, tbl: 'items', op: 'insert', payload: { id: 1 } };
const emit = () => {};
test('offline adoption blocks interrupted work and rejects stale reviews', async () => {
	const store = createSyntheticCheckpointStore({ synthetic: true });
	const cp = createSyncCheckpoint<number>({
		scope,
		store,
		synthetic: true,
		authorize: () => true,
		verifyReview: async (d) => d.actor === 'operator',
		validate: Number.isSafeInteger
	});
	await expect(cp.read()).rejects.toThrow();
	await expect(cp.review({ ...baseline, actor: 'other' })).rejects.toThrow();
	await cp.review({ ...baseline, interrupted: true });
	await expect(cp.begin(1, {})).rejects.toThrow();
	const p = (await cp.read()).pending!;
	const review = {
		...baseline,
		expected: 1,
		attempt: p.id,
		action: 'repair' as const
	};
	await cp.review(review);
	await expect(cp.review(review)).rejects.toThrow();
	expect((await cp.read()).accepted).toBe(0);
});
test('invalid pages never partially apply and remain blocked after restart', async () => {
	for (const bad of [
		{ ...row, seq: 2, payload: '{' },
		{ ...row, seq: 0 },
		row,
		{ ...row, seq: 2, op: 'constructor' }
	]) {
		const cp = await checkpoint();
		let calls = 0;
		for (let i = 0; i < 2; i++) {
			const s = source({ checkpoint: cp, poll: () => [row, bad] });
			await s.start(() => {
				calls++;
			});
			s.stop();
		}
		expect(calls).toBe(0);
		const before = await cp.read();
		expect(before.pending?.kind).toBe('invalid');
		await cp.review({
			...baseline,
			expected: before.revision,
			attempt: before.pending!.id,
			action: 'exclude',
			accepted: 2
		});
		expect((await cp.read()).accepted).toBe(2);
	}
});
test('stop during poll fences delivery and probes', async () => {
	const gate = Promise.withResolvers<void>(),
		ready = Promise.withResolvers<void>();
	const cp = await checkpoint();
	let calls = 0;
	const s = source({
		checkpoint: cp,
		poll: async () => {
			ready.resolve();
			await gate.promise;
			return [row];
		}
	});
	const run = s.start(() => {
		calls++;
	});
	await ready.promise;
	const probe = s.probe!(new AbortController().signal);
	s.stop();
	gate.resolve();
	await run;
	await expect(probe).rejects.toThrow();
	expect(calls).toBe(0);
	expect((await cp.read()).pending).toBeUndefined();
});
test('uncertain acknowledgement waits for exact lookup without redelivery', async () => {
	const cp = await checkpoint();
	let sends = 0,
		seen = '';
	const s = source({
		checkpoint: cp,
		poll: () => [row],
		onProcessed: (_, id) => {
			seen = id;
			throw Error('private');
		}
	});
	await s.start(() => {
		sends++;
	});
	s.stop();
	expect((await cp.read()).accepted).toBe(0);
	await s.start(() => {
		sends++;
	});
	s.stop();
	expect(sends).toBe(1);
	const recovered = source({
		checkpoint: cp,
		poll: () => [],
		lookup: async (d) =>
			d.id === seen && d.batch.upto === 1 ? 'accepted' : 'unknown'
	});
	await recovered.start(emit);
	recovered.stop();
	expect((await cp.read()).accepted).toBe(1);
});
test('only a durable receiver gets the identical saved delivery again', async () => {
	const cp = await checkpoint();
	const ids: string[] = [];
	const s = source({
		checkpoint: cp,
		poll: () => [row],
		receiver: {
			durableIdempotency: true,
			accept: async (d) => {
				ids.push(d.id);
				if (ids.length === 1) throw Error();
			}
		}
	});
	await s.start(emit);
	s.stop();
	await s.start(emit);
	s.stop();
	expect(ids).toHaveLength(2);
	expect(ids[0]).toBe(ids[1]);
	expect((await cp.read()).accepted).toBe(1);
});
test.skipIf(!process.env.ABS_SYNC_TEST_DATABASE_URL)(
	'PostgreSQL reserves once, protects state and recovers a lost commit acknowledgement',
	async () => {
		const db = new SQL(process.env.ABS_SYNC_TEST_DATABASE_URL!, { max: 4 });
		const schema = 'checkpoint_' + crypto.randomUUID().replaceAll('-', '');
		try {
			await db.unsafe('CREATE SCHEMA ' + schema);
			await db.begin(async (tx) => {
				await tx.unsafe('SET LOCAL search_path TO ' + schema);
				await tx.unsafe(syncCheckpointMigration).simple();
			});
			const store = createPostgresCheckpointStore({
				codec: {
					seal: async (s) => Buffer.from(s).toString('base64'),
					open: async (s) => Buffer.from(s, 'base64').toString()
				},
				query: async (statement, args) => {
					const rows = await db.begin(async (tx) => {
						await tx.unsafe('SET LOCAL search_path TO ' + schema);
						return await tx.unsafe(statement, args);
					});
					if (
						args.length === 4 &&
						JSON.parse(args[3]!).action === 'complete'
					)
						throw Error('lost ack');
					return rows;
				}
			});
			const cp = await checkpoint(store);
			const attempts = await Promise.allSettled([
				cp.begin(1, row),
				cp.begin(1, row)
			]);
			expect(
				attempts.filter((r) => r.status === 'fulfilled')
			).toHaveLength(1);
			const active = await cp.read();
			await cp.finish(active.pending!.id, 1);
			expect((await cp.read()).accepted).toBe(1);
			expect(
				await db.unsafe(
					'SELECT * FROM ' +
						schema +
						".absolute_sync_reviews WHERE jsonb_typeof(decision)='object'"
				)
			).toHaveLength(3);
		} finally {
			await db.unsafe('DROP SCHEMA ' + schema + ' CASCADE');
			await db.close();
		}
	}
);
