import { test, expect } from 'bun:test';
import {
	captureMigrationInventory as capture,
	migrationDifference,
	reconcileOnlineMigration as online
} from '../src/engine/migration';
const scope = {
	tenant: 'a',
	stream: 'orders',
	schema: '1',
	tables: [{ name: 'orders', key: ['id'] }],
	maxRows: 10
};
const before = { id: 1, name: 'abc' },
	after = { id: 1, name: 'def' };
const scan = (rows: (typeof before)[], sequence = 0) =>
	capture({ ...scope, sequence, read: async () => rows });
test('inventory rejects ambiguous keys and overflow, detects same-count replacements and edits', async () => {
	await expect(scan([before, before])).rejects.toThrow();
	await expect(
		scan(Array.from({ length: 11 }, (_, id) => ({ ...before, id })))
	).rejects.toThrow();
	const a = await scan([before]);
	expect(migrationDifference(a, await scan([after])).changed).toBe(1);
	expect(
		migrationDifference(a, await scan([{ ...before, id: 2 }]))
	).toMatchObject({ added: 1, missing: 1 });
	expect(migrationDifference(a, await scan([before])).exact).toBe(true);
});
test('online migration accepts only complete captured changes under stable head', async () => {
	const baseline = await scan([before]);
	const opts = {
		baseline,
		maxBatches: 2,
		fence: async () => 1,
		scan: () => scan([after], 1),
		journal: {
			tenant: 'a',
			stream: 'orders',
			durable: true as const,
			append: async () => 1,
			bounds: async () => ({ floor: 0, head: 1 }),
			next: async () => ({
				sequence: 1,
				schemaRevision: '1',
				invalidations: [],
				changes: [
					{
						table: 'orders',
						change: { op: 'update' as const, row: after }
					}
				]
			})
		}
	};
	expect((await online(opts)).digest).toBe((await opts.scan()).digest);
	let head = 1;
	await expect(
		online({ ...opts, fence: async () => head++ })
	).rejects.toThrow();
	await expect(
		online({ ...opts, scan: () => scan([before], 1) })
	).rejects.toThrow();
	await expect(
		online({
			...opts,
			journal: { ...opts.journal, next: async () => null }
		})
	).rejects.toThrow();
	await expect(
		online({
			...opts,
			journal: {
				...opts.journal,
				bounds: async () => ({ head: 1, floor: 1 })
			}
		})
	).rejects.toThrow();
});
