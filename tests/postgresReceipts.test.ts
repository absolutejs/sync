import { describe, test, expect } from 'bun:test';
import { SQL } from 'bun';
import {
	createPostgresMutationRunner,
	postgresMutationReceiptsMigration
} from '../src/adapters/postgres/receipts';

const url = process.env.ABS_SYNC_TEST_DATABASE_URL;
describe.skipIf(!url)(
	'Postgres durable mutation receipts (real database)',
	() => {
		test('concurrent replay, scope isolation, argument mismatch and atomic rollback', async () => {
			const sql = new SQL(url!, { max: 4 });
			const schema = `sync_receipt_test_${crypto.randomUUID().replaceAll('-', '')}`;
			try {
				await sql.unsafe(`CREATE SCHEMA "${schema}"`);
				await sql.begin(async (tx) => {
					await tx.unsafe(`SET LOCAL search_path TO "${schema}"`);
					await tx.unsafe(postgresMutationReceiptsMigration);
					await tx.unsafe(
						'CREATE TABLE effects (id text PRIMARY KEY)'
					);
				});
				const run = createPostgresMutationRunner({
					transaction: <R>(fn: (tx: SQL) => Promise<R>) =>
						sql.begin(async (tx) => {
							await tx.unsafe(
								`SET LOCAL search_path TO "${schema}"`
							);
							return fn(tx as unknown as SQL);
						}) as Promise<R>,
					query: async (tx, statement, params) =>
						Array.from(await tx.unsafe(statement, params))
				});
				let executions = 0;
				const operation = {
					scope: 'alice',
					operationId: 'one',
					name: 'create',
					args: { b: 2, a: 1 }
				};
				const execute = async (handle: unknown) => {
					executions++;
					await (handle as SQL).unsafe(
						'INSERT INTO effects VALUES ($1)',
						['alice']
					);
					return { id: 'alice' };
				};
				const results = await Promise.all([
					run(operation, execute),
					run(operation, execute)
				]);
				expect(executions).toBe(1);
				expect(
					results.filter((result) => result.replayed)
				).toHaveLength(1);
				expect(results[0]?.result).toEqual({ id: 'alice' });
				expect(
					(await run({ ...operation, args: { a: 1, b: 2 } }, execute))
						.replayed
				).toBe(true);
				await expect(
					run({ ...operation, args: { a: 3 } }, execute)
				).rejects.toThrow('different arguments');
				await run({ ...operation, scope: 'bob' }, async (handle) => {
					await (handle as SQL).unsafe(
						'INSERT INTO effects VALUES ($1)',
						['bob']
					);
					return undefined;
				});
				expect(
					(await run({ ...operation, scope: 'bob' }, execute)).result
				).toBeUndefined();
				const failed = { ...operation, operationId: 'failed' };
				await expect(
					run(failed, async (handle) => {
						await (handle as SQL).unsafe(
							'INSERT INTO effects VALUES ($1)',
							['rollback']
						);
						throw new Error('injected failure');
					})
				).rejects.toThrow('injected failure');
				const recovered = await run(failed, async (handle) => {
					await (handle as SQL).unsafe(
						'INSERT INTO effects VALUES ($1)',
						['rollback']
					);
					return true;
				});
				expect(recovered.replayed).toBe(false);
				await expect(
					run(
						{ ...operation, operationId: 'bad-result' },
						async (handle) => {
							await (handle as SQL).unsafe(
								'INSERT INTO effects VALUES ($1)',
								['invalid']
							);
							return new Date();
						}
					)
				).rejects.toThrow('JSON');
				await run(
					{ ...operation, operationId: 'bad-result' },
					async (handle) => {
						await (handle as SQL).unsafe(
							'INSERT INTO effects VALUES ($1)',
							['invalid']
						);
						return null;
					}
				);
			} finally {
				await sql.unsafe(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
				await sql.close();
			}
		}, 30000);
	}
);

import {
	createPostgresSessionFence,
	reviewPostgresReceipt,
	type PostgresReceiptDatabase
} from '../src/adapters/postgres/receipts';
import {
	createSyncEngine,
	defineMutation,
	createSyncConnection,
	headlessSyncRoute
} from '../src/engine';

test.skipIf(!url)(
	'managed receipt migration, rollback, replay and competing grant revocation',
	async () => {
		const sql = new SQL(url!, { max: 4 });
		const schema = 'managed_' + crypto.randomUUID().replaceAll('-', '');
		try {
			await sql.unsafe('CREATE SCHEMA ' + schema);
			const db: PostgresReceiptDatabase<SQL> = {
				transaction: <R>(fn: (t: SQL) => Promise<R>) =>
					sql.begin(async (tx) => {
						await tx.unsafe('SET LOCAL search_path TO ' + schema);
						return fn(tx as unknown as SQL);
					}) as Promise<R>,
				query: async (tx, q, args) =>
					Array.from(await tx.unsafe(q, args))
			};
			const q = (text: string) => db.transaction((t) => t.unsafe(text));
			await q(postgresMutationReceiptsMigration);
			await q(
				"INSERT INTO absolute_sync_session_grants(scope,expires_at) VALUES ('s',now()+interval '1 hour')"
			);
			await q('CREATE TABLE effects (id serial primary key)');
			const run = createPostgresMutationRunner(db),
				fence = createPostgresSessionFence(db);
			const op = {
				scope: 's',
				operationId: 'old',
				name: 'write',
				args: null
			};
			await run(op, async () => 42);
			const old = new Bun.CryptoHasher('sha256')
				.update('{"args":null,"name":"write"}')
				.digest('hex');
			await q(
				"UPDATE absolute_sync_mutation_receipts SET format=1,fingerprint='" +
					old +
					"'"
			);
			await q(
				"INSERT INTO absolute_sync_mutation_receipts(scope,operation_id,fingerprint,result) VALUES ('s','unknown','x','{}')"
			);
			await expect(run(op, async () => 0)).rejects.toThrow('review');
			const decision = {
				...op,
				reviewer: 'operator',
				evidence: 'source',
				disposition: 'adopt' as const
			};
			await expect(
				reviewPostgresReceipt(db, decision, async () => false)
			).rejects.toThrow();
			await reviewPostgresReceipt(db, decision, async () => true);
			await expect(run(op, async () => 0)).rejects.toThrow('review');
			await reviewPostgresReceipt(
				db,
				{ ...decision, operationId: 'unknown', disposition: 'fence' },
				async () => true
			);
			await expect(
				run({ ...op, operationId: 'unknown' }, async () => 0)
			).rejects.toThrow('fenced');
			expect((await run(op, async () => 0)).result).toBe(42);
			await expect(
				run({ ...op, args: undefined }, async () => 0)
			).rejects.toThrow('different');
			let valid = true,
				invoked = 0;
			const engine = createSyncEngine({
				sessionKey: () => (valid ? 's' : 'revoked'),
				authorizeSession: () => true,
				durableMutations: { scope: () => 's', run, fence }
			});
			engine.registerWriter('effects', {
				insert: async (_, __, tx: SQL) =>
					(
						await tx.unsafe(
							'INSERT INTO effects DEFAULT VALUES RETURNING id'
						)
					)[0],
				update: () => {},
				delete: () => {}
			});
			engine.registerMutation(
				defineMutation({
					name: 'write',
					handler: async (args: { rotate?: boolean }, _, actions) => {
						invoked++;
						await actions.insert('effects', {});
						if (args.rotate) valid = false;
						return { invoked };
					}
				})
			);
			const request = { name: 'write', args: {}, operationId: 'socket' };
			const socket = createSyncConnection({
				engine,
				ctx: {},
				send: () => {}
			});
			await socket.handle({
				type: 'managed',
				sessionKey: 's',
				frame: { type: 'mutate', mutationId: 1, ...request }
			});
			socket.close();
			const route = headlessSyncRoute(engine, {
				resolveContext: () => ({})
			});
			const retry = () =>
				route({
					query: {},
					body: { version: 2, sessionKey: 's', mutations: [request] }
				});
			expect((await retry()).mutations[0]).toMatchObject({
				status: 'ack',
				result: { invoked: 1 }
			});
			expect(invoked).toBe(1);
			await expect(
				engine.runMutation(
					'write',
					{ rotate: true },
					{},
					{ operationId: 'rollback', sessionKey: 's' }
				)
			).rejects.toThrow();
			expect(await q('SELECT * FROM effects')).toHaveLength(1);
			expect(
				await q(
					"SELECT * FROM absolute_sync_mutation_receipts WHERE operation_id='rollback'"
				)
			).toHaveLength(0);
			valid = true;
			let revoked = false;
			let pending: Promise<unknown> | undefined;
			await db.transaction(async (tx) => {
				expect(await fence(tx, 's')).toBe(true);
				pending = q(
					"UPDATE absolute_sync_session_grants SET revoked_at=now() WHERE scope='s'"
				).then(() => {
					revoked = true;
				});
				await Bun.sleep(30);
				expect(revoked).toBe(false);
			});
			await pending;
			expect(revoked).toBe(true);
			expect((await retry()).mutations[0]?.status).toBe('reject');
			await expect(
				engine.runMutation(
					'write',
					{},
					{},
					{ operationId: 'denied', sessionKey: 's' }
				)
			).rejects.toThrow();
			expect(invoked).toBe(2);
		} finally {
			await sql.unsafe('DROP SCHEMA ' + schema + ' CASCADE');
			await sql.close();
		}
	},
	15000
);
