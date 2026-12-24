import { createHash } from 'node:crypto';
import {
	assertSequence,
	validateJournalBatch,
	type ChangeJournal
} from './journal';

export type MigrationTable = { name: string; key: readonly string[] };
export type MigrationRow = Record<string, unknown>;
export type MigrationInventory = {
	tenant: string;
	stream: string;
	schema: string;
	sequence: number;
	tables: readonly MigrationTable[];
	rows: readonly (readonly [string, string])[];
	digest: string;
};
function check(v: unknown): asserts v {
	if (!v) throw Error('Invalid or incomplete migration evidence');
}
const hash = (s: string) => createHash('sha256').update(s).digest('hex');
function canonical(v: unknown): string {
	if (v === null || typeof v === 'string' || typeof v === 'boolean')
		return JSON.stringify(v);
	if (
		typeof v === 'number' &&
		Number.isFinite(v) &&
		(!Number.isInteger(v) || Number.isSafeInteger(v))
	)
		return JSON.stringify(v);
	if (typeof v === 'bigint') return 'i' + String(v);
	if (v instanceof Uint8Array) return 'b' + Buffer.from(v).toString('base64');
	if (Array.isArray(v)) return '[' + Array.from(v, canonical).join(',') + ']';
	check(
		typeof v === 'object' && Object.getPrototypeOf(v) === Object.prototype
	);
	return (
		'{' +
		Object.keys(v)
			.sort()
			.map(
				(k) =>
					JSON.stringify(k) + ':' + canonical((v as MigrationRow)[k])
			)
			.join(',') +
		'}'
	);
}
const name = (s: string) =>
	typeof s === 'string' && s.trim() && s.length <= 256;
function record(table: MigrationTable, row: MigrationRow) {
	check(row && Object.getPrototypeOf(row) === Object.prototype);
	const key = table.key.map((k) => {
		const v = row[k];
		check(Object.hasOwn(row, k) && v != null);
		return v;
	});
	return [hash(canonical([table.name, key])), hash(canonical(row))] as const;
}
function finish(
	scope: Pick<
		MigrationInventory,
		'tenant' | 'stream' | 'schema' | 'sequence' | 'tables'
	>,
	map: Map<string, string>
) {
	const rows = [...map].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
	const { tenant, stream, schema, sequence, tables } = scope;
	const body = { tenant, stream, schema, sequence, tables, rows };
	return { ...body, digest: hash(canonical(body)) };
}
/** Host reads all tables, reviewed schema and journal position in one consistent snapshot.
 * Use lossless projections (decimal/time as text) identical to the transactional journal. */
export async function captureMigrationInventory(options: {
	tenant: string;
	stream: string;
	schema: string;
	sequence: number;
	tables: readonly MigrationTable[];
	maxRows: number;
	read: (table: string, limit: number) => Promise<readonly MigrationRow[]>;
}): Promise<MigrationInventory> {
	const { read, maxRows, ...input } = options,
		scope = structuredClone(input);
	assertSequence(scope.sequence);
	check(
		[scope.tenant, scope.stream, scope.schema].every(name) &&
			Number.isSafeInteger(maxRows) &&
			maxRows > 0 &&
			maxRows <= 1000000
	);
	check(
		scope.tables.length &&
			scope.tables.length <= 1000 &&
			new Set(scope.tables.map((t) => t.name)).size ===
				scope.tables.length
	);
	const map = new Map<string, string>();
	for (const table of scope.tables) {
		check(
			name(table.name) &&
				table.key.length &&
				table.key.every(name) &&
				new Set(table.key).size === table.key.length
		);
		const rows = await read(table.name, maxRows - map.size + 1);
		check(Array.isArray(rows) && rows.length + map.size <= maxRows);
		for (const row of rows) {
			const [id, value] = record(table, row);
			check(!map.has(id));
			map.set(id, value);
		}
	}
	return finish(scope, map);
}
function validate(i: MigrationInventory) {
	const map = new Map(i.rows);
	check(map.size === i.rows.length && finish(i, map).digest === i.digest);
	assertSequence(i.sequence);
	return map;
}
/** No counts-only approvals. Review this digest independently, including the exact pre/post inventories. */
export function migrationDifference(
	before: MigrationInventory,
	after: MigrationInventory
) {
	check(
		before.tenant === after.tenant &&
			before.stream === after.stream &&
			after.sequence === before.sequence
	);
	const a = validate(before),
		b = validate(after);
	let missing = 0,
		changed = 0,
		added = 0;
	for (const [id, value] of a)
		if (!b.has(id)) missing++;
		else if (b.get(id) !== value) changed++;
	for (const id of b.keys()) if (!a.has(id)) added++;
	return {
		missing,
		changed,
		added,
		exact: before.digest === after.digest,
		digest: hash(canonical([before.digest, after.digest]))
	};
}
/** Caller holds the writer fence through the fresh scan, replay and admission decision.
 * Read the fence from the same transaction as the candidate snapshot. */
export async function reconcileOnlineMigration<Tx>(options: {
	baseline: MigrationInventory;
	journal: ChangeJournal<Tx>;
	maxBatches: number;
	fence: () => Promise<number>;
	scan: () => Promise<MigrationInventory>;
}) {
	const { journal, fence, scan, maxBatches } = options,
		base = structuredClone(options.baseline);
	const map = validate(base);
	check(
		journal.durable === true &&
			journal.tenant === base.tenant &&
			journal.stream === base.stream &&
			Number.isSafeInteger(maxBatches) &&
			maxBatches > 0 &&
			maxBatches <= 10000
	);
	const head = await fence();
	assertSequence(head);
	const bounds = await journal.bounds();
	assertSequence(bounds.floor);
	check(
		bounds.head === head &&
			bounds.floor <= base.sequence &&
			head >= base.sequence &&
			head - base.sequence <= maxBatches
	);
	for (let n = base.sequence; n < head; n++) {
		const batch = await journal.next(n);
		check(
			batch &&
				batch.sequence === n + 1 &&
				batch.schemaRevision === base.schema
		);
		validateJournalBatch(batch);
		for (const { table, change } of batch.changes) {
			const spec = base.tables.find((t) => t.name === table);
			check(spec);
			const [id, value] = record(spec, change.row as MigrationRow);
			check(change.op === 'insert' ? !map.has(id) : map.has(id));
			if (change.op === 'delete') {
				check(map.get(id) === value);
				map.delete(id);
			} else map.set(id, value);
			check(map.size <= 1000000);
		}
	}
	const expected = finish({ ...base, sequence: head }, map);
	const current = structuredClone(await scan());
	check(
		migrationDifference(expected, current).exact && (await fence()) === head
	);
	return expected;
}
