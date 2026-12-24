import type { ClusterChange } from './cluster';
import {
	createSyncCheckpoint,
	type SyncCheckpointOptions,
	type SyncReview
} from './checkpoint';

export type JournalBatch = {
	changes: ClusterChange[];
	invalidations: string[];
};
/** One immutable tenant stream. Append with the business transaction, never a second connection. */
export type ChangeJournal<Tx = unknown> = {
	readonly tenant: string;
	readonly stream: string;
	readonly durable: true;
	append: (tx: Tx, batch: JournalBatch) => Promise<number>;
	bounds: () => Promise<{ floor: number; head: number }>;
	next: (
		after: number
	) => Promise<(JournalBatch & { sequence: number }) | null>;
};
export function assertSequence(n: number) {
	if (!Number.isSafeInteger(n) || n < 0)
		throw Error('Invalid journal position');
}
export function validateJournalBatch(batch: JournalBatch) {
	if (
		!Array.isArray(batch.changes) ||
		!Array.isArray(batch.invalidations) ||
		!(batch.changes.length + batch.invalidations.length) ||
		batch.changes.length + batch.invalidations.length > 10000 ||
		batch.invalidations.some(
			(k) => typeof k !== 'string' || !k.trim() || k.length > 490
		) ||
		batch.changes.some(
			({ table, change }) =>
				typeof table !== 'string' ||
				!table.trim() ||
				!['insert', 'update', 'delete'].includes(change.op) ||
				change.row === undefined
		)
	)
		throw Error('Invalid journal batch');
}
export function createJournalConsumer<Tx>(
	journal: ChangeJournal<Tx>,
	options: Omit<
		SyncCheckpointOptions<number>,
		'validate' | 'scope' | 'verifyNoEffect' | 'synthetic'
	> & { consumer: string; account: string; configuration: string }
) {
	const { consumer, account, configuration } = options;
	if (journal.durable !== true || !consumer.trim() || !journal.stream.trim())
		throw Error('Durable consumer required');
	const checkpoint = createSyncCheckpoint<number>({
		store: options.store,
		authorize: options.authorize,
		verifyReview: options.verifyReview,
		scope: {
			tenant: journal.tenant,
			source: JSON.stringify(['journal', journal.stream, consumer]),
			target: consumer,
			account,
			configuration
		},
		validate: (n) => Number.isSafeInteger(n) && Number(n) >= 0
	});
	async function bounds(n: number) {
		assertSequence(n);
		const { floor, head } = await journal.bounds();
		assertSequence(floor);
		assertSequence(head);
		if (n < floor || n > head)
			throw Error('Journal gap requires reviewed resync');
	}
	return Object.freeze({
		inspect: checkpoint.read,
		async review(input: SyncReview<number>) {
			const d = structuredClone(input);
			if (d.action === 'adopt' || d.action === 'resync') {
				if (d.interrupted)
					throw Error('Resolve interrupted work before adoption');
				await bounds(d.accepted);
			} else {
				const row = await checkpoint.read();
				if (d.action === 'confirm') {
					if (d.accepted !== row.accepted + 1)
						throw Error('Expected exact batch');
				} else if (d.action !== 'repair')
					throw Error('Unsupported journal review');
			}
			return checkpoint.review(d);
		},
		async claim() {
			const row = await checkpoint.read();
			if (row.pending) throw Error('Unresolved journal claim');
			const batch = await journal.next(row.accepted);
			if (!batch) {
				await bounds(row.accepted);
				return null;
			}
			if (batch.sequence !== row.accepted + 1)
				throw Error('Journal gap requires reviewed resync');
			validateJournalBatch(batch);
			const claim = await checkpoint.begin(row.revision, {
				sequence: batch.sequence
			});
			const id = claim.pending!.id;
			await checkpoint.guard(id, 'deliver');
			const position = row.accepted + 1;
			return {
				batch,
				attempt: id,
				acknowledge: () => checkpoint.finish(id, position)
			};
		}
	});
}
