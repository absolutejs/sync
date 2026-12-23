import type { SyncCheckpoint } from './checkpoint';
import type { ChangeSource, EmitChange, ParsedChange, RowOp } from './types';

/**
 * A database-agnostic CDC {@link ChangeSource} that tails an append-only
 * changelog (outbox) table and emits its rows into the engine.
 *
 * This is the portable way to catch out-of-band writes on databases without a
 * native push channel — MySQL (no `LISTEN/NOTIFY`) and SQLite (no update hook
 * reachable from the JS runtime). Install per-table triggers that append to the
 * changelog (see `@absolutejs/sync/mysql` and `/sqlite`), then poll it here. It
 * is also a fine fallback for Postgres when you'd rather not run `LISTEN`.
 *
 * Validate the entire page before dispatch. Uncertain deliveries keep their claim.
 */

const OP_BY_NAME: Record<string, RowOp> = {
	insert: 'insert',
	INSERT: 'insert',
	update: 'update',
	UPDATE: 'update',
	delete: 'delete',
	DELETE: 'delete'
};

/** One changelog row, as returned by your `poll` query. */
export type OutboxRow = {
	/** Monotonic sequence (the cursor advances to the max seen). */
	seq: number;
	/** Source table the change happened on. */
	tbl: string;
	/** `insert` | `update` | `delete` (upper- or lower-case). */
	op: string;
	/** The row's captured values — a JSON string or an already-parsed object. */
	payload: unknown;
};

/**
 * Default changelog-row parser: normalizes `op`, JSON-parses a string `payload`,
 * and returns undefined for malformed rows. The source blocks the entire page.
 */
export const parseOutboxRow = (row: OutboxRow): ParsedChange | undefined => {
	if (
		!row ||
		typeof row.tbl !== 'string' ||
		!row.tbl.trim() ||
		typeof row.op !== 'string' ||
		!Object.hasOwn(OP_BY_NAME, row.op)
	) {
		return undefined;
	}
	const op = OP_BY_NAME[row.op];
	if (op === undefined) {
		return undefined;
	}
	let payload: unknown = row.payload;
	if (typeof payload === 'string') {
		try {
			payload = JSON.parse(payload);
		} catch {
			return undefined;
		}
	}
	if (
		typeof payload !== 'object' ||
		payload === null ||
		Array.isArray(payload)
	) {
		return undefined;
	}
	return { table: row.tbl, change: { op, row: payload } };
};

export type PollingBatch = {
	since: number;
	upto: number;
	changes: ParsedChange[];
};
export type PollingDelivery = {
	id: string;
	batch: PollingBatch;
	signal: AbortSignal;
};
export type PollingChangeSourceOptions = {
	checkpoint: SyncCheckpoint<number>;
	poll: (
		since: number,
		signal: AbortSignal
	) => Promise<OutboxRow[]> | OutboxRow[];
	intervalMs?: number;
	maxRows?: number;
	parse?: (row: OutboxRow) => ParsedChange | undefined;
	/** Part of delivery. A failed callback holds the batch for verification. */
	onProcessed?: (upto: number, id: string) => void | Promise<void>;
	onError?: (error: Error) => void;
	/** Verify all effects including acknowledgement for this exact batch. */
	lookup?: (delivery: PollingDelivery) => Promise<'accepted' | 'unknown'>;
	/** Takes ownership of the complete delivery, including any pruning.
	 * The receiver must atomically deduplicate this exact batch by id indefinitely. */
	receiver?: {
		durableIdempotency: true;
		accept: (delivery: PollingDelivery, emit: EmitChange) => Promise<void>;
	};
};
const cursor = (n: number) => Number.isSafeInteger(n) && n >= 0;
function validate(
	rows: OutboxRow[],
	since: number,
	parse: NonNullable<PollingChangeSourceOptions['parse']>
): PollingBatch {
	let upto = since;
	const changes: ParsedChange[] = [];
	for (const row of rows) {
		if (!row || !cursor(row.seq) || row.seq <= upto)
			throw Error('Unordered page');
		upto = row.seq;
		const parsed = parse(row);
		if (
			!parsed ||
			typeof parsed.table !== 'string' ||
			!parsed.table.trim() ||
			!['insert', 'update', 'delete'].includes(parsed.change.op) ||
			!parsed.change.row ||
			typeof parsed.change.row !== 'object' ||
			Array.isArray(parsed.change.row)
		)
			throw Error('Invalid change');
		const json = JSON.stringify(parsed, function (key, value) {
			if (
				value === undefined ||
				typeof value === 'function' ||
				typeof value === 'symbol' ||
				(typeof value === 'number' && !Number.isFinite(value)) ||
				this[key] !== value
			)
				throw Error('Invalid payload');
			return value;
		});
		changes.push(JSON.parse(json));
	}
	const batch = { since, upto, changes };
	if (JSON.stringify(batch).length > 4194304) throw Error('Page too large');
	return batch;
}
export const createPollingChangeSource = (
	options: PollingChangeSourceOptions
): ChangeSource => {
	const {
		checkpoint,
		intervalMs = 1000,
		maxRows = 1000,
		parse = parseOutboxRow,
		receiver,
		onProcessed,
		lookup,
		poll,
		onError
	} = options;
	if (
		checkpoint?.contract !== 1 ||
		'startSeq' in options ||
		!cursor(intervalMs) ||
		!intervalMs ||
		intervalMs > 2147483647 ||
		!cursor(maxRows) ||
		!maxRows ||
		(receiver && (receiver.durableIdempotency !== true || onProcessed))
	)
		throw Error(
			'Invalid polling configuration. Provide a reviewed Sync checkpoint'
		);
	let controller: AbortController | undefined,
		timer: ReturnType<typeof setTimeout> | undefined;
	let failures = 0,
		complete = 0,
		started = 0;
	let lastError: string | null = null,
		lastErrorAt: number | null = null;
	const waiting = new Set<() => void>();
	const tick = async (emit: EmitChange, signal: AbortSignal) => {
		let blocked = false;
		try {
			const state = await checkpoint.read();
			signal.throwIfAborted();
			if (!cursor(state.accepted)) throw Error('Invalid watermark');
			let pending = state.pending;
			const retry = !!pending;
			if (!pending) {
				const rows = await poll(state.accepted, signal);
				signal.throwIfAborted();
				let batch: PollingBatch | undefined;
				try {
					if (!Array.isArray(rows) || rows.length > maxRows)
						throw Error('Invalid batch');
					if (rows.length)
						batch = validate(rows, state.accepted, parse);
				} catch {
					blocked = true;
					await checkpoint.begin(
						state.revision,
						{ reason: 'invalid-page', since: state.accepted },
						true
					);
					throw Error('Review required');
				}
				if (batch)
					pending = (await checkpoint.begin(state.revision, batch))
						.pending;
			}
			if (pending) {
				blocked = true;
				const { id, kind } = pending;
				const batch = pending.payload as PollingBatch;
				if (
					kind !== 'work' ||
					!batch ||
					batch.since !== state.accepted ||
					!cursor(batch.upto) ||
					batch.upto <= batch.since ||
					!Array.isArray(batch.changes) ||
					!batch.changes.length
				)
					throw Error('Review required');
				const delivery = () => ({
					id,
					batch: structuredClone(batch),
					signal
				});
				const live = async (step: string) => {
					signal.throwIfAborted();
					await checkpoint.guard(id, step);
					signal.throwIfAborted();
				};
				const send: EmitChange = async (table, change) => {
					await live('emit');
					await emit(table, change);
				};
				let verified = false;
				if (retry && lookup) {
					await live('lookup');
					verified = (await lookup(delivery())) === 'accepted';
				}
				if (!verified) {
					if (receiver) {
						await live('receive');
						await receiver.accept(delivery(), send);
					} else {
						if (retry) throw Error('Review required');
						for (const change of batch.changes)
							await send(change.table, change.change);
						if (onProcessed) {
							await live('acknowledge');
							await onProcessed(batch.upto, id);
						}
					}
				}
				await live('accept');
				await checkpoint.finish(id, batch.upto);
				blocked = false;
			}
			signal.throwIfAborted();
			failures = 0;
			complete = started;
			lastError = null;
			lastErrorAt = null;
			for (const done of [...waiting]) done();
		} catch {
			if (signal.aborted) return;
			failures = blocked ? 3 : failures + 1;
			lastError = blocked
				? 'Polling checkpoint requires review'
				: 'Polling source failed';
			lastErrorAt = Date.now();
			try {
				onError?.(Error(lastError));
			} catch {
				/* Diagnostics cannot stop the worker. */
			}
		}
	};
	const loop = async (emit: EmitChange, signal: AbortSignal) => {
		if (signal.aborted) return;
		started++;
		await tick(emit, signal);
		if (!signal.aborted)
			timer = setTimeout(() => void loop(emit, signal), intervalMs);
	};
	return {
		name: 'polling',
		state: () => ({
			connected: !!controller && failures < 3,
			lastError,
			lastErrorAt
		}),
		probe: (signal) =>
			new Promise<void>((resolve, reject) => {
				const target = started + 1,
					owner = controller;
				const done = () => {
					const stopped =
						signal.aborted || !owner || owner.signal.aborted;
					if (!stopped && complete < target) return;
					waiting.delete(done);
					signal.removeEventListener('abort', done);
					if (stopped) reject(Error('Poll unavailable'));
					else resolve();
				};
				waiting.add(done);
				signal.addEventListener('abort', done, { once: true });
				done();
			}),
		start: async (emit) => {
			if (controller) return;
			controller = new AbortController();
			await loop(emit, controller.signal);
		},
		stop: () => {
			controller?.abort();
			controller = undefined;
			clearTimeout(timer);
			for (const done of [...waiting]) done();
		}
	};
};
