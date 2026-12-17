import {
	createSyncCollection,
	type SyncCollectionOptions
} from '../client/syncCollection';

type Canary = { id: string };
type Target = Pick<
	SyncCollectionOptions<Canary>,
	'url' | 'params' | 'webSocketImpl' | 'serializer'
>;
export type DeliveryProbeOptions = {
	/** Reserved, access-controlled collection of probe rows. */
	collection: string;
	/** One fresh subscription per intended client route. */
	targets: readonly Target[];
	/** Resolve only after the transaction commits. */
	write: (id: string, signal: AbortSignal) => Promise<unknown>;
	/** Read through an independent database connection. No caches or pending writes. */
	read: (id: string, signal: AbortSignal) => Promise<Canary | null>;
	/** Idempotently remove exactly this row, including after an ambiguous write failure. */
	remove: (id: string, signal: AbortSignal) => Promise<unknown>;
	timeoutMs?: number;
	signal?: AbortSignal;
};
type Stage = 'subscribe' | 'preflight' | 'write' | 'read' | 'delivery';
export type DeliveryProbeReport = {
	package: '@absolutejs/sync';
	contract: 1;
	kind: 'committed-delivery';
	observedAt: number;
	expected: number;
	ready: number;
	delivered: number;
	committed: boolean;
	cleanup: 'unnecessary' | 'verified' | 'unverified';
	outcome: Stage | 'cleanup' | 'complete' | 'aborted' | 'timeout';
};

// A timed-out driver can still settle. Never race a late write with its delete.
async function bounded<T>(
	work: (signal: AbortSignal) => Promise<T>,
	ms: number,
	parent?: AbortSignal
) {
	const controller = new AbortController();
	const abort = () => controller.abort();
	const timer = setTimeout(abort, ms);
	parent?.addEventListener('abort', abort, { once: true });
	try {
		if (parent?.aborted) abort();
		const signal = controller.signal;
		signal.throwIfAborted();
		const stopped = new Promise<never>((_, reject) =>
			signal.addEventListener('abort', () => reject(signal.reason), {
				once: true
			})
		);
		return await Promise.race([stopped, work(signal)]);
	} finally {
		clearTimeout(timer);
		parent?.removeEventListener('abort', abort);
	}
}

/** Measure one real write and its client deliveries. Only use isolated probe data. */
export async function probeSyncDelivery(
	options: DeliveryProbeOptions
): Promise<DeliveryProbeReport> {
	const {
		collection,
		targets,
		timeoutMs = 5000,
		signal,
		write,
		read,
		remove
	} = options;
	if (
		!collection?.trim() ||
		!Array.isArray(targets) ||
		targets.length < 1 ||
		targets.length > 32 ||
		!Number.isInteger(timeoutMs) ||
		timeoutMs < 1 ||
		timeoutMs > 30000 ||
		[write, read, remove].some((fn) => typeof fn !== 'function')
	)
		throw new RangeError(
			'Supply a dedicated collection, 1–32 targets, write/read/remove and a 1–30000 ms timeout.'
		);
	const id = crypto.randomUUID();
	const expected = targets.length;
	const close: (() => void)[] = [];
	let stage: Stage = 'subscribe',
		ready = 0,
		delivered = 0,
		committed = false;
	let outcome: DeliveryProbeReport['outcome'] = 'complete';
	let cleanup: DeliveryProbeReport['cleanup'] = 'unnecessary';
	let pending: Promise<unknown> | undefined;
	let deadline: AbortSignal | undefined;
	try {
		await bounded(
			async (active) => {
				deadline = active;
				let subscribed!: () => void,
					received!: () => void,
					failed!: (err: Error) => void;
				const initial = new Promise<void>((resolve) => {
					subscribed = resolve;
				});
				const delivery = new Promise<void>((resolve) => {
					received = resolve;
				});
				const failure = new Promise<never>((_, reject) => {
					failed = reject;
				});
				const fail = () => failed(new Error('Subscription failed'));
				// Observe failures even between awaits. Never include server error text.
				void failure.catch(() => {});
				for (const target of targets) {
					const client = createSyncCollection<Canary>({
						collection,
						url: target.url,
						params: target.params,
						webSocketImpl: target.webSocketImpl,
						serializer: target.serializer,
						reconnectMs: 0,
						onError: fail
					});
					let opened = false,
						seen = false;
					const unsubscribe = client.subscribe((state) => {
						if (state.status !== 'ready' || active.aborted) return;
						if (!opened) {
							opened = true;
							if (++ready === expected) subscribed();
						}
						if (!seen && state.data.some((row) => row?.id === id)) {
							if (!pending) {
								fail();
								return;
							}
							seen = true;
							if (++delivered === expected) received();
						}
					});
					close.push(() => {
						unsubscribe();
						client.close();
					});
				}
				await Promise.race([initial, failure]);
				active.throwIfAborted();
				stage = 'preflight';
				if ((await Promise.race([read(id, active), failure])) !== null)
					throw new Error();
				active.throwIfAborted();
				stage = 'write';
				pending = Promise.resolve().then(() => {
					active.throwIfAborted();
					return write(id, active);
				});
				await Promise.race([pending, failure]);
				active.throwIfAborted();
				stage = 'read';
				if (
					(await Promise.race([read(id, active), failure]))?.id !== id
				)
					throw new Error();
				committed = true;
				active.throwIfAborted();
				stage = 'delivery';
				await Promise.race([delivery, failure]);
			},
			timeoutMs,
			signal
		);
	} catch {
		outcome = signal?.aborted
			? 'aborted'
			: deadline?.aborted
				? 'timeout'
				: stage;
	} finally {
		for (const stop of close) stop();
		if (pending) {
			cleanup = 'unverified';
			try {
				await bounded(
					async (active) => {
						await pending?.catch(() => {});
						// A slow driver may settle after our deadline. Still attempt a scoped delete.
						await remove(
							id,
							active.aborted ? AbortSignal.timeout(5000) : active
						);
						active.throwIfAborted();
						if ((await read(id, active)) !== null)
							throw new Error();
					},
					Math.min(timeoutMs, 5000)
				);
				cleanup = 'verified';
			} catch {
				if (outcome === 'complete') outcome = 'cleanup';
			}
		}
	}
	return {
		package: '@absolutejs/sync',
		contract: 1,
		kind: 'committed-delivery',
		observedAt: Date.now(),
		expected,
		ready,
		delivered,
		committed,
		cleanup,
		outcome
	};
}
