import { SQL } from 'bun';
import { expect, test } from 'bun:test';
import { createSyncEngine } from '../src/engine';
import {
	createPostgresDocumentStore,
	postgresDocumentsMigration,
	postgresMutationReceiptsMigration,
	createPostgresMutationRunner,
	createPostgresSessionFence,
	type PostgresReceiptDatabase
} from '../src/adapters/postgres';
import {
	rgaText,
	createTextCrdt,
	compact,
	mergeTextState,
	textOf,
	type TextCrdtAdapter
} from '../src/crdt';
test('old state cannot revive compacted text, conflicting IDs fail and emoji edits preserve neighbors', () => {
	const a = createTextCrdt('a'),
		b = createTextCrdt('a');
	a.setText('😀B');
	b.setText('x');
	expect(() => a.merge(b.state())).toThrow('Conflicting');
	a.setText('😀C');
	expect(a.text()).toBe('😀C');
	const old = a.state();
	a.setText('');
	const state = compact(a.state());
	expect(textOf(mergeTextState(old, state))).toBe('');
	const fresh = createTextCrdt('a', state);
	fresh.setText('x');
	fresh.merge(old);
	expect(fresh.text()).toBe('x');
	expect(() =>
		createSyncEngine().registerCrdt('notes', { body: rgaText })
	).toThrow('registerDocument');
});
const url = process.env.ABS_SYNC_TEST_DATABASE_URL;
export function exercise<S>(name: string, adapter: TextCrdtAdapter<S>) {
	test.skipIf(!url)(
		name +
			' locked edits, receipt rollback, offline adoption, compaction and permanent deletion',
		async () => {
			const sql = new SQL(url!, { max: 4 });
			const schema = 'doc_' + crypto.randomUUID().replaceAll('-', '');
			try {
				await sql.unsafe('CREATE SCHEMA ' + schema);
				const db: PostgresReceiptDatabase<SQL> = {
					transaction: <R>(run: (tx: SQL) => Promise<R>) =>
						sql.begin(async (tx) => {
							await tx.unsafe(
								'SET LOCAL search_path TO ' + schema
							);
							return run(tx as unknown as SQL);
						}) as Promise<R>,
					query: async (tx, q, params) =>
						Array.from(await tx.unsafe(q, params))
				};
				await db.transaction(async (tx) => {
					await tx.unsafe(postgresDocumentsMigration);
					await tx.unsafe(postgresMutationReceiptsMigration);
					await tx.unsafe(
						"INSERT INTO absolute_sync_session_grants VALUES ('alice',now()+interval '1 hour',null)"
					);
				});
				const store = createPostgresDocumentStore(db);
				let access = true,
					withdraw = false;
				const scope = () => 'alice';
				const engine = createSyncEngine({
					sessionKey: scope,
					authorizeSession: () => access,
					durableMutations: {
						scope,
						run: createPostgresMutationRunner(db),
						fence: createPostgresSessionFence(db)
					}
				});
				engine.registerDocument({
					collection: 'notes',
					adapter,
					store: {
						...store,
						save: async (...args) => {
							await store.save(...args);
							if (withdraw) access = false;
						}
					},
					tenant: () => 'org',
					authorize: async () => access,
					verifyText: async (_tx, _key, _text, r) =>
						r.evidence === 'verified'
				});
				const send = (
					action: string,
					args: object,
					operationId: string = crypto.randomUUID()
				) =>
					engine.runMutation(
						'notes:' + action,
						{ id: 'x', ...args },
						{},
						{ sessionKey: scope(), operationId }
					) as Promise<{ generation: string; revision: number }>;
				const key = { tenant: 'org', collection: 'notes', id: 'x' };
				const review = {
					operator: 'o',
					reason: 'migration',
					evidence: 'verified'
				};
				await expect(
					send('adopt', {
						text: 'Z',
						review: { ...review, evidence: 'missing' }
					})
				).rejects.toThrow();
				const { generation } = await send('adopt', {
					text: 'Z',
					review
				});
				const changes: unknown[] = [];
				const subscription = await engine.subscribe({
					collection: 'notes',
					params: { id: 'x' },
					ctx: {},
					sessionKey: scope(),
					onDiff: (diff) => changes.push(diff)
				});
				const initial = (await store.read(key))!.body as S;
				const edits = ['A', 'B'].map((v) => {
					const c = adapter.create(crypto.randomUUID(), initial);
					c.setText('Z' + v);
					return { body: c.state(), generation };
				});
				await Promise.all(
					edits.map((edit, i) => send('merge', edit, 'merge' + i))
				);
				const merged = (await store.read(key))!;
				const text = adapter.textOf(merged.body as S);
				expect([...text].sort().join('')).toBe('ABZ');
				expect(merged.revision).toBe(3);
				expect(changes.length).toBeGreaterThan(0);
				subscription.unsubscribe();
				await send('merge', edits[0]!, 'merge0');
				expect((await store.read(key))!.revision).toBe(3);
				withdraw = true;
				await expect(send('merge', edits[0]!)).rejects.toThrow();
				withdraw = false;
				access = true;
				expect((await store.read(key))!.revision).toBe(3);
				const next = await send('rebase', {
					generation,
					revision: 3,
					text,
					review
				});
				await expect(send('merge', edits[1]!)).rejects.toThrow();
				expect(next.generation).not.toBe(generation);
				await send('delete', next);
				await expect(send('create', { text: 'new' })).rejects.toThrow();
				await expect(
					send('merge', { ...edits[0], generation: next.generation })
				).rejects.toThrow();
				expect((await store.read(key))!.body).toBeNull();
			} finally {
				await sql.unsafe(
					'DROP SCHEMA IF EXISTS ' + schema + ' CASCADE'
				);
				await sql.close();
			}
		},
		15000
	);
}
exercise('rga', rgaText);

// Opt-in local compatibility suite. CI needs only the first-party backend.
if (process.env.ABS_SYNC_TEST_ADAPTERS === '1') {
	for (const name of ['yjs', 'automerge', 'loro']) {
		const module = await import(
			'../../sync-adapters/' + name + '/src/index.ts'
		);
		exercise(name, module[name + 'Text']);
	}
}
