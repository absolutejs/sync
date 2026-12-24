import { SQL } from 'bun';
import { test, expect } from 'bun:test';
import {
	createSyncEngine,
	createJournalConsumer,
	createInMemoryClusterBus,
	createPostgresCheckpointStore,
	syncCheckpointMigration,
	defineMutation
} from '../src/engine';
import {
	postgresChangeJournalMigration,
	createPostgresChangeJournal,
	postgresMutationReceiptsMigration,
	createPostgresMutationRunner,
	createPostgresSessionFence,
	type PostgresReceiptDatabase
} from '../src/adapters/postgres';

test('direct row buses require an explicit fixture', async () => {
	await expect(
		createSyncEngine().connectCluster(createInMemoryClusterBus())
	).rejects.toThrow('journal');
});
const url = process.env.ABS_SYNC_TEST_DATABASE_URL;
test.skipIf(!url)(
	'journal orders commits, fences consumers, survives missed wakeups and invalidates idle peers',
	async () => {
		const sql = new SQL(url!, { max: 5 });
		const schema = 'journal_' + crypto.randomUUID().replaceAll('-', '');
		const stops: Array<() => Promise<void>> = [];
		try {
			await sql.unsafe('CREATE SCHEMA ' + schema);
			const db: PostgresReceiptDatabase<SQL> = {
				transaction: <R>(run: (tx: SQL) => Promise<R>) =>
					sql.begin(async (tx) => {
						await tx.unsafe('SET LOCAL search_path TO ' + schema);
						return run(tx as unknown as SQL);
					}) as Promise<R>,
				query: async (tx, q, p) => Array.from(await tx.unsafe(q, p))
			};
			const query = (q: string, p: string[] = []) =>
				db.transaction((tx) => db.query(tx, q, p));
			await db.transaction(async (tx) => {
				await tx.unsafe(postgresChangeJournalMigration);
				await tx.unsafe(syncCheckpointMigration);
				await tx.unsafe(postgresMutationReceiptsMigration);
				await tx.unsafe(
					"INSERT INTO absolute_sync_session_grants VALUES ('s',now()+interval '1 hour',null)"
				);
			});
			const vault = new Map<string, string>();
			const codec = {
				seal: async (v: string) => {
					const k = crypto.randomUUID();
					vault.set(k, v);
					return k;
				},
				open: async (k: string) => vault.get(k)!
			};
			const journal = createPostgresChangeJournal(db, {
				tenant: 't',
				stream: 'orders',
				codec
			});
			const batch = {
				changes: [1, 2].map((id) => ({
					table: 'items',
					change: { op: 'insert' as const, row: { id } }
				})),
				invalidations: []
			};
			const append = () =>
				db.transaction((tx) => journal.append(tx, batch));
			await expect(
				db.transaction(async (tx) => {
					await journal.append(tx, batch);
					throw Error('rollback');
				})
			).rejects.toThrow();
			expect(await journal.next(0)).toBeNull();
			expect((await Promise.all([append(), append()])).sort()).toEqual([
				1, 2
			]);
			const consumer = () =>
				createJournalConsumer(journal, {
					consumer: 'billing',
					configuration: 'v1',
					account: 'acct',
					store: createPostgresCheckpointStore({ query, codec }),
					authorize: () => true,
					verifyReview: async () => true
				});
			const review = {
				actor: 'admin',
				evidence: 'report',
				workersStopped: true as const
			};
			await consumer().review({
				...review,
				action: 'adopt',
				expected: 0,
				accepted: 0
			});
			const results = await Promise.allSettled([
				consumer().claim(),
				consumer().claim()
			]);
			expect(
				results.filter((x) => x.status === 'fulfilled')
			).toHaveLength(1);
			const winner = results.find(
				(x) => x.status === 'fulfilled'
			)!.value!;
			expect(winner.batch.changes).toHaveLength(2);
			await expect(consumer().claim()).rejects.toThrow();
			await winner.acknowledge();
			await expect(winner.acknowledge()).rejects.toThrow();
			expect((await consumer().inspect()).accepted).toBe(1);
			await journal.trim(2);
			await expect(consumer().claim()).rejects.toThrow();
			await consumer().review({
				...review,
				action: 'resync',
				accepted: 2,
				expected: 3
			});
			expect(await consumer().claim()).toBeNull();
			const rows: { id: number }[] = [];
			const diffs: unknown[] = [];
			let ended = 0;
			const scope = () => 's';
			const engine = createSyncEngine({
				journal,
				journalTenant: (ctx) => (ctx === 'other' ? 'other' : 't'),
				journalPollMs: 20,
				sessionKey: scope,
				authorizeSession: () => true,
				durableMutations: {
					scope,
					run: createPostgresMutationRunner(db),
					fence: createPostgresSessionFence(db)
				}
			});
			const bus = createInMemoryClusterBus();
			const sent: unknown[] = [];
			bus.subscribe((msg) => {
				sent.push(msg);
			});
			const stop = await engine.connectCluster(bus);
			stops.push(stop);
			engine.register({
				name: 'items',
				hydrate: () => [...rows],
				match: () => true
			});
			const subscribe = (since?: string) =>
				engine.subscribe({
					collection: 'items',
					sessionKey: 's',
					ctx: {},
					params: undefined,
					onDiff: (d) => diffs.push(d),
					onReactiveEnd: () => ended++,
					...(since ? { since } : {})
				});
			await expect(engine.verifySession('other', 's')).rejects.toThrow();
			const initial = await subscribe();
			rows.push({ id: 1 }, { id: 2 });
			await append();
			const wait = async (check: () => boolean) => {
				for (let i = 0; i < 100 && !check(); i++) await Bun.sleep(10);
				expect(check()).toBe(true);
			};
			await wait(() => diffs.length === 1);
			rows.length = 0;
			engine.registerMutation(
				defineMutation({
					name: 'remove',
					handler: async (_, __, actions) => {
						await actions.change('items', {
							op: 'delete',
							row: { id: 1 }
						});
						return true;
					}
				})
			);
			for (let i = 0; i < 2; i++)
				await engine.runMutation(
					'remove',
					{},
					{},
					{ operationId: 'once', sessionKey: 's' }
				);
			await wait(() => diffs.length === 2);
			expect((await journal.bounds()).head).toBe(4);
			expect(JSON.stringify(sent)).not.toContain('items');
			bus.publish({
				origin: 'peer',
				changes: batch.changes,
				originVersion: 2
			});
			await Bun.sleep(60);
			expect(diffs.length).toBe(2);
			const fresh = await subscribe(initial.cursor);
			expect(fresh.catchup).toBeUndefined();
			expect(fresh.initial).toEqual([]);
			await db.transaction(async (tx) => {
				await tx.unsafe(
					"UPDATE absolute_sync_session_grants SET revoked_at=now() WHERE scope='s'"
				);
				await journal.append(tx, { changes: [], invalidations: ['s'] });
			});
			await wait(() => ended === 2);
			await subscribe();
			await db.transaction(async (tx) => {
				await journal.append(tx, batch);
				await tx.unsafe(
					"UPDATE absolute_sync_batches SET sealed='missing' WHERE seq=6"
				);
			});
			await wait(() => ended === 3);
			await stop();
			await expect(subscribe()).rejects.toThrow();
		} finally {
			for (const stop of stops) await stop();
			await sql.unsafe('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
			await sql.close();
		}
	}
);
