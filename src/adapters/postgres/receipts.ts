import type { DurableMutationRunner } from '../../engine/mutation';

/** Minimal parameterized SQL seam; use the SAME transaction passed to execute. */
export type PostgresReceiptDatabase<Tx> = {
	transaction: <R>(run: (tx: Tx) => Promise<R>) => Promise<R>;
	query: (
		tx: Tx,
		statement: string,
		parameters: unknown[]
	) => Promise<Record<string, unknown>[]>;
};

export const postgresMutationReceiptsMigration = `CREATE TABLE IF NOT EXISTS absolute_sync_mutation_receipts (
 scope text NOT NULL,
 operation_id text NOT NULL,
 fingerprint text NOT NULL,
 result jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (scope, operation_id)
);
ALTER TABLE absolute_sync_mutation_receipts ADD COLUMN IF NOT EXISTS format smallint NOT NULL DEFAULT 1;
CREATE INDEX IF NOT EXISTS absolute_sync_unreviewed ON absolute_sync_mutation_receipts(format) WHERE format=1;
CREATE TABLE IF NOT EXISTS absolute_sync_receipt_reviews (
 scope text NOT NULL, operation_id text NOT NULL, reviewer text NOT NULL, evidence text NOT NULL,
 disposition text NOT NULL, reviewed_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY(scope,operation_id)
);
CREATE TABLE IF NOT EXISTS absolute_sync_session_grants (
 scope text PRIMARY KEY, expires_at timestamptz NOT NULL, revoked_at timestamptz
);`;

const canonical = (value: unknown): string => {
	if (
		value === null ||
		typeof value === 'string' ||
		typeof value === 'boolean'
	)
		return JSON.stringify(value);
	if (typeof value === 'number' && Number.isFinite(value))
		return JSON.stringify(value);
	if (Array.isArray(value)) return '[' + value.map(canonical).join(',') + ']';
	if (
		typeof value === 'object' &&
		value !== null &&
		Object.getPrototypeOf(value) === Object.prototype
	)
		return (
			'{' +
			Object.keys(value)
				.sort()
				.map(
					(key) =>
						JSON.stringify(key) +
						':' +
						canonical((value as Record<string, unknown>)[key])
				)
				.join(',') +
			'}'
		);
	throw new TypeError(
		'Durable Postgres mutations require JSON arguments/results'
	);
};

/** Atomic receipt and business writes, serialized by principal + operation id.
 * Keep receipts at least as long as clients can replay operations. Deleting them
 * permits old operations to execute again. No runtime DDL or automatic pruning.
 */
export const createPostgresMutationRunner =
	<Tx>(database: PostgresReceiptDatabase<Tx>): DurableMutationRunner =>
	async <R>(
		operation: Parameters<DurableMutationRunner>[0],
		execute: (tx: unknown) => Promise<R>,
		verifyReplay?: (tx: unknown) => Promise<void>
	) => {
		if (!operation.scope || !operation.operationId || !operation.name)
			throw new TypeError(
				'A scope, operation id and mutation name are required'
			);
		const fingerprint = await receiptHash(operation.name, operation.args);
		return database.transaction(async (tx) => {
			const pending = await database.query(
				tx,
				'SELECT 1 FROM absolute_sync_mutation_receipts WHERE format=1 LIMIT 1',
				[]
			);
			if (pending.length)
				throw Error('Offline Sync receipt review required');
			// Hash collisions only serialize unrelated work; the primary key remains exact.
			await database.query(
				tx,
				'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
				[JSON.stringify([operation.scope, operation.operationId])]
			);
			const [receipt] = await database.query(
				tx,
				'SELECT format, fingerprint, result FROM absolute_sync_mutation_receipts WHERE scope = $1 AND operation_id = $2',
				[operation.scope, operation.operationId]
			);
			if (receipt) {
				if (receipt.format !== 2)
					throw Error('Sync operation permanently fenced');
				if (receipt.fingerprint !== fingerprint)
					throw new Error(
						'Mutation operation id was already used with different arguments'
					);
				await verifyReplay?.(tx);
				const envelope = (
					typeof receipt.result === 'string'
						? JSON.parse(receipt.result)
						: receipt.result
				) as { value?: R };
				return { result: envelope.value as R, replayed: true };
			}
			const result = await execute(tx);
			// Serialize before committing so unsupported results roll back the writes.
			const envelope =
				result === undefined ? '{}' : canonical({ value: result });
			await database.query(
				tx,
				'INSERT INTO absolute_sync_mutation_receipts (scope, operation_id, fingerprint, result, format) VALUES ($1, $2, $3, $4::jsonb,2)',
				[operation.scope, operation.operationId, fingerprint, envelope]
			);
			return { result, replayed: false };
		});
	};

async function receiptHash(name: string, args: unknown, legacy = false) {
	const input = canonical(
		legacy
			? { name, args: args ?? null }
			: args === undefined
				? { name, format: 2 }
				: { name, format: 2, args }
	);
	return Array.from(
		new Uint8Array(
			await crypto.subtle.digest(
				'SHA-256',
				new TextEncoder().encode(input)
			)
		),
		(b) => b.toString(16).padStart(2, '0')
	).join('');
}

/** Grant scope is the full verified session key. Revocation updates the same row.
 * Use a new scope after every permission revision. Never resurrect a revoked grant. */
export const createPostgresSessionFence =
	<Tx>(database: PostgresReceiptDatabase<Tx>) =>
	async (tx: unknown, scope: string) => {
		const rows = await database.query(
			tx as Tx,
			'SELECT 1 FROM absolute_sync_session_grants WHERE scope=$1 AND revoked_at IS NULL AND expires_at > clock_timestamp() FOR SHARE',
			[scope]
		);
		return rows.length === 1;
	};

export type ReceiptReview = {
	scope: string;
	operationId: string;
	reviewer: string;
	evidence: string;
} & (
	| { disposition: 'fence' }
	| { disposition: 'adopt'; name: string; args: unknown }
);

/** Deploy only with old writers stopped. verify must check the original request
 * and stored result against independent records, including argument presence. */
export async function reviewPostgresReceipt<Tx>(
	db: PostgresReceiptDatabase<Tx>,
	decision: ReceiptReview,
	verify: (decision: ReceiptReview, result: unknown) => Promise<boolean>
) {
	const d = structuredClone(decision);
	if (
		![d.scope, d.operationId, d.reviewer, d.evidence].every(
			(v) => typeof v === 'string' && v.trim()
		) ||
		!(
			d.disposition === 'fence' ||
			(d.disposition === 'adopt' &&
				typeof d.name === 'string' &&
				d.name.trim() &&
				Object.hasOwn(d, 'args'))
		)
	)
		throw Error('Invalid receipt review');
	return db.transaction(async (tx) => {
		const ids = [d.scope, d.operationId];
		const [old] = await db.query(
			tx,
			'SELECT fingerprint,result FROM absolute_sync_mutation_receipts WHERE scope=$1 AND operation_id=$2 AND format=1 FOR UPDATE',
			ids
		);
		if (
			!old ||
			(await verify(structuredClone(d), structuredClone(old.result))) !==
				true
		)
			throw Error('Unverified Sync receipt');
		if (d.disposition === 'adopt') {
			if (old.fingerprint !== (await receiptHash(d.name, d.args, true)))
				throw Error('Legacy receipt mismatch');
			await db.query(
				tx,
				'UPDATE absolute_sync_mutation_receipts SET format=2,fingerprint=$3 WHERE scope=$1 AND operation_id=$2',
				[...ids, await receiptHash(d.name, d.args)]
			);
		} else
			await db.query(
				tx,
				"UPDATE absolute_sync_mutation_receipts SET format=3,fingerprint='',result='{}'::jsonb WHERE scope=$1 AND operation_id=$2",
				ids
			);
		await db.query(
			tx,
			'INSERT INTO absolute_sync_receipt_reviews(scope,operation_id,reviewer,evidence,disposition) VALUES ($1,$2,$3,$4,$5)',
			[...ids, d.reviewer, d.evidence, d.disposition]
		);
	});
}
