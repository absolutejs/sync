import type { PostgresReceiptDatabase } from './receipts';
import type {
	DocumentStore,
	DocumentKey,
	DocumentRecord
} from '../../engine/documents';
export const postgresDocumentsMigration = `CREATE TABLE IF NOT EXISTS absolute_sync_documents (
tenant text NOT NULL,collection text NOT NULL,id text NOT NULL,generation text NOT NULL,
revision bigint NOT NULL CHECK(revision>0),deleted boolean NOT NULL,body jsonb,
PRIMARY KEY(tenant,collection,id),CHECK(deleted=(body IS NULL)));
CREATE TABLE IF NOT EXISTS absolute_sync_document_reviews (
tenant text NOT NULL,collection text NOT NULL,id text NOT NULL,generation text NOT NULL,review jsonb NOT NULL,
created_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(tenant,collection,id,generation));`;
export function createPostgresDocumentStore<T>(
	db: PostgresReceiptDatabase<T>
): DocumentStore {
	const values = (key: DocumentKey) => [key.tenant, key.collection, key.id];
	const load = async (tx: T, key: DocumentKey, lock: boolean) => {
		const [row] = await db.query(
			tx,
			'SELECT generation,revision,deleted,body::text AS body FROM absolute_sync_documents WHERE tenant=$1 AND collection=$2 AND id=$3' +
				(lock ? ' FOR UPDATE' : ''),
			values(key)
		);
		if (!row) return;
		return {
			...row,
			body: row.body == null ? null : JSON.parse(String(row.body)),
			revision: Number(row.revision)
		} as DocumentRecord;
	};
	return {
		read: (key) => db.transaction((tx) => load(tx, key, false)),
		lock: async (tx, key) => {
			await db.query(
				tx as T,
				'SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
				[JSON.stringify(values(key))]
			);
			return load(tx as T, key, true);
		},
		save: async (tx, key, prior, row) => {
			const params = [
				...values(key),
				row.generation,
				row.revision,
				row.deleted,
				row.deleted ? null : JSON.stringify(row.body)
			];
			const result = await db.query(
				tx as T,
				prior === 0
					? 'INSERT INTO absolute_sync_documents (tenant,collection,id,generation,revision,deleted,body) VALUES ($1,$2,$3,$4,$5,$6,$7::text::jsonb) RETURNING id'
					: 'UPDATE absolute_sync_documents SET generation=$4,revision=$5,deleted=$6,body=$7::text::jsonb WHERE tenant=$1 AND collection=$2 AND id=$3 AND revision=$8 AND NOT deleted RETURNING id',
				prior === 0 ? params : [...params, prior]
			);
			if (result.length !== 1) throw Error('Document revision changed');
			if (row.review)
				await db.query(
					tx as T,
					'INSERT INTO absolute_sync_document_reviews(tenant,collection,id,generation,review) VALUES ($1,$2,$3,$4,$5::text::jsonb)',
					[...values(key), row.generation, JSON.stringify(row.review)]
				);
		}
	};
}
