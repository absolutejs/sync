import { expect } from 'bun:test';
import {
	captureMigrationInventory,
	reconcileOnlineMigration,
	createTransactionalCdc,
	type ChangeJournal
} from '../src/engine';
import type { JournalDatabase } from '../src/adapters/sqlJournal';

export const auth = () => {
	const vault = new Map<string, string>();
	return {
		tenant: 'ten',
		stream: 'stream',
		codec: {
			seal: async (s: string) => {
				const k = crypto.randomUUID();
				vault.set(k, s);
				return k;
			},
			open: async (k: string) => vault.get(k)!
		}
	};
};
export async function exercise<T>(
	journal: ChangeJournal<T> & { trim: (n: number) => Promise<void> },
	db: JournalDatabase<T>
) {
	let schema = 'old';
	const capture = createTransactionalCdc({
		journal,
		schemaRevision: 'reviewed',
		keys: { items: ['id'] },
		verifySchema: async () => schema
	});
	const write = (tx: T) =>
		capture(tx, [
			{ table: 'items', before: { id: 1 }, after: { id: 3 } },
			{ table: 'items', after: { id: 4 } }
		]);
	await expect(db.transaction(write)).rejects.toThrow('schema');
	schema = 'reviewed';
	await expect(
		db.transaction(async (tx) => {
			await write(tx);
			throw Error('rollback');
		})
	).rejects.toThrow();
	expect(await journal.next(0)).toBeNull();
	expect(await db.transaction(write)).toBe(1);
	const batch = await journal.next(0);
	expect(batch?.changes.map((c) => c.change.op)).toEqual([
		'delete',
		'insert',
		'insert'
	]);
	expect(batch?.changes.map((c) => c.change.row)).toEqual([
		{ id: 1 },
		{ id: 3 },
		{ id: 4 }
	]);
	const scan = (sequence: number, ids: number[]) =>
		captureMigrationInventory({
			tenant: journal.tenant,
			stream: journal.stream,
			sequence,
			schema,
			tables: [{ name: 'items', key: ['id'] }],
			maxRows: 10,
			read: async () => ids.map((id) => ({ id }))
		});
	const config = {
		baseline: await scan(0, [1]),
		journal,
		maxBatches: 5,
		fence: async () => (await journal.bounds()).head,
		scan: () => scan(1, [3, 4])
	};
	expect((await reconcileOnlineMigration(config)).digest).toBe(
		(await config.scan()).digest
	);
	await journal.trim(1);
	await expect(reconcileOnlineMigration(config)).rejects.toThrow();
	await expect(journal.next(0)).rejects.toThrow();
	expect(await journal.next(1)).toBeNull();
}
