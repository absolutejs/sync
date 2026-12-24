import type { PostgresReceiptDatabase } from './postgres/receipts';
import {
	assertSequence,
	validateJournalBatch,
	type ChangeJournal
} from '../engine/journal';

export type JournalDatabase<Tx> = PostgresReceiptDatabase<Tx>;
export type SqlJournalOptions = {
	tenant: string;
	stream: string;
	codec: {
		seal: (plain: string) => Promise<string>;
		open: (sealed: string) => Promise<string>;
	};
};
export function journalMigration(mysql: boolean) {
	const id = mysql ? 'VARBINARY(800)' : 'TEXT';
	const engine = mysql ? ' ENGINE=InnoDB' : '';
	return [
		'CREATE TABLE IF NOT EXISTS absolute_sync_heads(tenant ' +
			id +
			' NOT NULL,stream ' +
			id +
			' NOT NULL,head BIGINT NOT NULL,floor BIGINT NOT NULL,PRIMARY KEY(tenant,stream),CHECK(head>=floor AND floor>=0))' +
			engine,
		'CREATE TABLE IF NOT EXISTS absolute_sync_batches(tenant ' +
			id +
			' NOT NULL,stream ' +
			id +
			' NOT NULL,seq BIGINT NOT NULL,sealed ' +
			(mysql ? 'LONGTEXT' : 'TEXT') +
			' NOT NULL,PRIMARY KEY(tenant,stream,seq),FOREIGN KEY(tenant,stream) REFERENCES absolute_sync_heads(tenant,stream))' +
			engine
	];
}
function check(value: unknown): asserts value {
	if (!value)
		throw Error(
			'Invalid journal state or missing batch. Require reviewed resync'
		);
}
function position(value: unknown) {
	check(
		typeof value === 'number' ||
			typeof value === 'bigint' ||
			(typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value))
	);
	const n = Number(value);
	assertSequence(n);
	return n;
}
export function sqlJournal<Tx>(
	mysql: boolean,
	db: JournalDatabase<Tx>,
	options: SqlJournalOptions
): ChangeJournal<Tx> & { trim: (through: number) => Promise<void> } {
	const { tenant, stream, codec } = options;
	const keys = [tenant, stream];
	check(
		keys.every(
			(k) =>
				typeof k === 'string' &&
				k.trim() &&
				k === k.trim() &&
				k.length <= 200
		)
	);
	const where = 'tenant=? AND stream=?';
	const read = async (tx: Tx) => {
		const [r] = await db.query(
			tx,
			'SELECT head,floor FROM absolute_sync_heads WHERE ' + where,
			keys
		);
		const head = r ? position(r.head) : 0,
			floor = r ? position(r.floor) : 0;
		check(head >= floor);
		return { head, floor };
	};
	return Object.freeze<
		ChangeJournal<Tx> & { trim: (through: number) => Promise<void> }
	>({
		tenant,
		stream,
		durable: true,
		async append(tx, batch) {
			batch = structuredClone(batch);
			validateJournalBatch(batch);
			const upsert = mysql
				? ' ON DUPLICATE KEY UPDATE head=head+1'
				: ' ON CONFLICT(tenant,stream) DO UPDATE SET head=head+1';
			await db.query(
				tx,
				'INSERT INTO absolute_sync_heads(tenant,stream,head,floor) VALUES(?,?,1,0)' +
					upsert,
				keys
			);
			const { head: sequence } = await read(tx);
			check(sequence > 0);
			const plain = JSON.stringify(
				{ tenant, stream, sequence, batch },
				(_, v: unknown) => {
					check(
						v !== undefined &&
							typeof v !== 'function' &&
							typeof v !== 'symbol' &&
							(typeof v !== 'number' || Number.isFinite(v))
					);
					return v;
				}
			);
			check(new TextEncoder().encode(plain).length <= 8388608);
			const sealed = await codec.seal(plain);
			check(
				typeof sealed === 'string' &&
					sealed &&
					sealed !== plain &&
					(await codec.open(sealed)) === plain
			);
			await db.query(
				tx,
				'INSERT INTO absolute_sync_batches(tenant,stream,seq,sealed) VALUES(?,?,?,?)',
				[...keys, sequence, sealed]
			);
			const [stored] = await db.query(
				tx,
				'SELECT sealed FROM absolute_sync_batches WHERE ' +
					where +
					' AND seq=?',
				[...keys, sequence]
			);
			check(stored?.sealed === sealed);
			return sequence;
		},
		bounds: () => db.transaction(read),
		async next(after) {
			assertSequence(after);
			const [r] = await db.transaction((tx) =>
				db.query(
					tx,
					'SELECT h.head,h.floor,b.sealed FROM absolute_sync_heads h LEFT JOIN absolute_sync_batches b ON h.tenant=b.tenant AND h.stream=b.stream AND b.seq=? WHERE h.tenant=? AND h.stream=?',
					[after + 1, ...keys]
				)
			);
			if (!r) {
				check(after === 0);
				return null;
			}
			const head = position(r.head);
			check(position(r.floor) <= after && after <= head);
			if (after === head) return null;
			check(typeof r.sealed === 'string');
			const data = JSON.parse(await codec.open(r.sealed));
			check(
				data.tenant === tenant &&
					data.stream === stream &&
					data.sequence === after + 1
			);
			validateJournalBatch(data.batch);
			return { ...data.batch, sequence: data.sequence };
		},
		async trim(through) {
			assertSequence(through);
			await db.transaction(async (tx) => {
				await db.query(
					tx,
					'UPDATE absolute_sync_heads SET floor=? WHERE ' +
						where +
						' AND floor<=? AND head>=?',
					[through, ...keys, through, through]
				);
				check((await read(tx)).floor === through);
				await db.query(
					tx,
					'DELETE FROM absolute_sync_batches WHERE ' +
						where +
						' AND seq<=?',
					[...keys, through]
				);
			});
		}
	});
}
export function revisions(mysql: boolean, tables: string[]) {
	check(
		tables.length &&
			tables.length <= 1024 &&
			new Set(tables.map((k) => k.toLowerCase())).size === tables.length
	);
	const registry = 'absolute_sync_table_revisions';
	const sql = [
		'CREATE TABLE IF NOT EXISTS ' +
			registry +
			' (table_name ' +
			(mysql
				? 'VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin'
				: 'TEXT') +
			' PRIMARY KEY, revision BIGINT NOT NULL DEFAULT 0)' +
			(mysql ? ' ENGINE=InnoDB' : '')
	];
	for (const table of tables) {
		check(
			/^[a-zA-Z_][a-zA-Z0-9_]{0,37}$/.test(table) &&
				!/^absolute_sync_/i.test(table)
		);
		sql.push(
			'INSERT INTO ' +
				registry +
				" (table_name,revision) VALUES ('" +
				table +
				"',0)" +
				(mysql
					? ' ON DUPLICATE KEY UPDATE revision=revision'
					: ' ON CONFLICT(table_name) DO NOTHING')
		);
		for (const op of ['insert', 'delete', 'update']) {
			const trigger = 'absolute_sync_rev_' + table + '_' + op;
			const update =
				'UPDATE ' +
				registry +
				" SET revision=revision+1 WHERE table_name='" +
				table +
				"'";
			const body = mysql
				? 'BEGIN ' +
					update +
					"; IF ROW_COUNT() <> 1 THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='revision unavailable'; END IF; END"
				: 'BEGIN ' +
					update +
					"; SELECT CASE WHEN changes()<>1 THEN RAISE(ABORT,'revision unavailable') END; END";
			sql.push(
				'DROP TRIGGER IF EXISTS ' + trigger,
				'CREATE TRIGGER ' +
					trigger +
					' AFTER ' +
					op.toUpperCase() +
					' ON `' +
					table +
					'` FOR EACH ROW ' +
					body
			);
		}
	}
	return sql;
}
