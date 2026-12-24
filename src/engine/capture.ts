import type { ChangeJournal, JournalBatch } from './journal';
type Image = Record<string, unknown>;
export type CapturedWrite = { table: string } & (
	| { before: Image; after?: Image }
	| { before?: Image; after: Image }
);
export function createTransactionalCdc<Tx>(options: {
	journal: ChangeJournal<Tx>;
	schemaRevision: string;
	verifySchema: (tx: Tx) => Promise<string>;
	keys: Record<string, readonly string[]>;
}) {
	const { journal, schemaRevision, verifySchema } = options;
	const keys = structuredClone(options.keys);
	if (
		!schemaRevision.trim() ||
		schemaRevision.length > 200 ||
		journal.durable !== true ||
		!Object.keys(keys).length
	)
		throw Error('Reviewed CDC schema required');
	return async (
		tx: Tx,
		writes: readonly CapturedWrite[],
		invalidations: string[] = []
	) => {
		const batch: JournalBatch = {
			schemaRevision,
			changes: [],
			invalidations: [...invalidations]
		};
		if (!Array.isArray(writes) || writes.length > 10000)
			throw Error('Unbounded CDC batch');
		for (const { table, before, after } of structuredClone(writes)) {
			if (!Object.hasOwn(keys, table) || (!before && !after))
				throw Error('Unknown CDC write');
			const key = (row: Image) => {
				const fields = keys[table]!;
				if (
					!fields.length ||
					Array.isArray(row) ||
					Object.getPrototypeOf(row) !== Object.prototype
				)
					throw Error('Invalid CDC key');
				return JSON.stringify(
					fields.map((k) => {
						const v = row[k];
						if (
							!Object.hasOwn(row, k) ||
							!(typeof v === 'string' || Number.isSafeInteger(v))
						)
							throw Error('Invalid CDC identity');
						return v;
					})
				);
			};
			const old = before === undefined ? undefined : key(before);
			const next = after === undefined ? undefined : key(after);
			if (before && old !== next)
				batch.changes.push({
					table,
					change: { op: 'delete', row: before }
				});
			if (after)
				batch.changes.push({
					table,
					change: {
						op: old === next ? 'update' : 'insert',
						row: after
					}
				});
		}
		if ((await verifySchema(tx)) !== schemaRevision)
			throw Error('CDC schema requires review');
		return journal.append(tx, batch);
	};
}
