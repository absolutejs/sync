import type { PostgresReceiptDatabase } from './receipts';
import {
	assertSequence,
	validateJournalBatch,
	type ChangeJournal
} from '../../engine/journal';

export const postgresChangeJournalMigration = `
CREATE TABLE IF NOT EXISTS absolute_sync_heads(
 tenant text NOT NULL,stream text NOT NULL,head bigint NOT NULL DEFAULT 0,floor bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(tenant,stream),CHECK(head>=floor AND floor>=0));
CREATE TABLE IF NOT EXISTS absolute_sync_batches(
 tenant text NOT NULL,stream text NOT NULL,seq bigint NOT NULL,sealed text NOT NULL,
 PRIMARY KEY(tenant,stream,seq),FOREIGN KEY(tenant,stream) REFERENCES absolute_sync_heads(tenant,stream));`;

export function createPostgresChangeJournal<Tx>(
	db: PostgresReceiptDatabase<Tx>,
	options: {
		tenant: string;
		stream: string;
		codec: {
			seal: (plain: string) => Promise<string>;
			open: (sealed: string) => Promise<string>;
		};
	}
): ChangeJournal<Tx> & { trim: (through: number) => Promise<void> } {
	const { tenant, stream, codec } = options;
	const keys = [tenant, stream];
	if (keys.some((k) => !k.trim() || k.trim() !== k || k.length > 200))
		throw Error('Invalid stream identity');
	const where = 'tenant=$1 AND stream=$2';
	const check = (n: number) => {
		assertSequence(n);
		return n;
	};
	const invalid = () => {
		throw Error(
			'Journal unavailable or retention gap. Require verified resync'
		);
	};
	const decode = (row: Record<string, unknown> | undefined) => ({
		head: check(Number(row?.head ?? 0)),
		floor: check(Number(row?.floor ?? 0))
	});
	return Object.freeze<
		ChangeJournal<Tx> & { trim: (through: number) => Promise<void> }
	>({
		tenant,
		stream,
		durable: true as const,
		async append(tx, batch) {
			batch = structuredClone(batch);
			validateJournalBatch(batch);
			// A row lock orders commits. A sequence alone would allow a later number to commit first.
			const [row] = await db.query(
				tx,
				'INSERT INTO absolute_sync_heads(tenant,stream,head) VALUES($1,$2,1) ON CONFLICT(tenant,stream) DO UPDATE SET head=absolute_sync_heads.head+1 RETURNING head',
				keys
			);
			const sequence = check(Number(row?.head));
			const plain = JSON.stringify(
				{ tenant, stream, sequence, batch },
				(_key, v: unknown) => {
					if (
						v === undefined ||
						typeof v === 'function' ||
						typeof v === 'symbol' ||
						(typeof v === 'number' && !Number.isFinite(v))
					)
						invalid();
					return v;
				}
			);
			if (new TextEncoder().encode(plain).length > 8388608) invalid();
			const sealed = await codec.seal(plain);
			if (
				!sealed ||
				typeof sealed !== 'string' ||
				sealed === plain ||
				(await codec.open(sealed)) !== plain
			)
				invalid();
			const inserted = await db.query(
				tx,
				'INSERT INTO absolute_sync_batches VALUES($1,$2,$3,$4) RETURNING seq',
				[...keys, sequence, sealed]
			);
			if (Number(inserted[0]?.seq) !== sequence) invalid();
			return sequence;
		},
		bounds: () =>
			db.transaction(async (tx) =>
				decode(
					(
						await db.query(
							tx,
							'SELECT head,floor FROM absolute_sync_heads WHERE ' +
								where,
							keys
						)
					)[0]
				)
			),
		async next(after) {
			check(after);
			const [row] = await db.transaction((tx) =>
				db.query(
					tx,
					'SELECT head,floor,sealed FROM absolute_sync_heads LEFT JOIN (SELECT * FROM absolute_sync_batches WHERE seq=$3) b USING(tenant,stream) WHERE ' +
						where,
					[...keys, after + 1]
				)
			);
			if (!row) {
				if (after === 0) return null;
				return invalid();
			}
			const { floor, head } = decode(row);
			if (after < floor || after > head) invalid();
			if (after === head) return null;
			if (typeof row.sealed !== 'string') return invalid();
			const data = JSON.parse(await codec.open(row.sealed));
			if (
				data.tenant !== tenant ||
				data.stream !== stream ||
				data.sequence !== after + 1
			)
				invalid();
			validateJournalBatch(data.batch);
			return { ...data.batch, sequence: data.sequence };
		},
		async trim(through) {
			check(through);
			await db.transaction(async (tx) => {
				if (
					!(
						await db.query(
							tx,
							'UPDATE absolute_sync_heads SET floor=$3 WHERE ' +
								where +
								' AND floor<=$3 AND head>=$3 RETURNING head',
							[...keys, through]
						)
					).length
				)
					invalid();
				await db.query(
					tx,
					'DELETE FROM absolute_sync_batches WHERE ' +
						where +
						' AND seq<=$3',
					[...keys, through]
				);
			});
		}
	});
}
