import type { TableRevisionSource } from './revisions';
import type { ClusterBus } from './cluster';
import {
	assertSequence,
	validateJournalBatch,
	type JournalBatch,
	type ChangeJournal
} from './journal';

export async function followJournal(
	journal: ChangeJournal,
	pollMs: number,
	bus: ClusterBus,
	origin: string,
	refresh: (batch: JournalBatch, current: () => boolean) => Promise<void>,
	clear: () => void,
	revisions?: TableRevisionSource
) {
	if (!Number.isSafeInteger(pollMs) || pollMs < 10 || pollMs > 30000)
		throw Error('Invalid journal poll interval');
	let position: number | undefined,
		epoch = 0,
		stopped = false,
		ready = false,
		active = false,
		requested = false;
	const reset = () => {
		epoch++;
		ready = false;
		position = undefined;
		clear();
	};
	const revisionConnection = revisions?.connect(() => void poll());
	async function drain(token: number) {
		const current = () => !stopped && token === epoch;
		if (position === undefined) {
			const { head, floor } = await journal.bounds();
			if (!current()) return;
			assertSequence(head);
			assertSequence(floor);
			if (floor > head) throw Error('Journal gap');
			position = head;
		}
		await revisionConnection?.reconcile(
			(tables) =>
				refresh(
					{
						changes: tables.map((table) => ({
							table,
							change: { op: 'update', row: {} }
						})),
						invalidations: []
					},
					current
				),
			current
		);
		if (!current()) return;
		for (let n = 0; n < 64 && current(); n++) {
			const batch = await journal.next(position);
			if (!current()) return;
			if (!batch) {
				ready = true;
				return;
			}
			validateJournalBatch(batch);
			if (
				revisions &&
				batch.schemaRevision !== undefined &&
				batch.schemaRevision !== revisions.schemaRevision
			) {
				await revisionConnection?.block();
				throw Error('CDC schema mismatch');
			}
			if (batch.sequence !== position + 1) throw Error('Journal gap');
			await refresh(batch, current);
			if (!current()) return;
			position = batch.sequence;
		}
	}
	async function poll() {
		if (stopped) return;
		if (active) {
			requested = true;
			return;
		}
		active = true;
		const token = epoch;
		let timer: ReturnType<typeof setTimeout> | undefined;
		try {
			await Promise.race([
				drain(token),
				new Promise<never>((_, reject) => {
					timer = setTimeout(
						() => reject(Error('Journal timeout')),
						5000
					);
				})
			]);
		} catch {
			if (!stopped) reset();
		} finally {
			clearTimeout(timer);
			active = false;
			if (requested && !stopped) {
				requested = false;
				void poll();
			}
		}
	}
	const timer = setInterval(() => void poll(), pollMs);
	timer.unref?.();
	await poll();
	if (!ready) {
		stopped = true;
		revisionConnection?.stop();
		clearInterval(timer);
		throw Error('Journal not ready');
	}
	return {
		ready: () => ready,
		poll,
		wake: () => {
			if (!stopped) {
				void poll();
				void Promise.resolve()
					.then(() => bus.publish({ changes: [], origin }))
					.catch(() => undefined);
			}
		},
		stop: () => {
			stopped = true;
			revisionConnection?.stop();
			clearInterval(timer);
			reset();
		}
	};
}
