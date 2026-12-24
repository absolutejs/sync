import type { createJournalConsumer } from './journal';
type Feed = ReturnType<typeof createJournalConsumer>;
export type CdcHttpOptions = {
	/** Authenticate the caller, verify origin/CSRF and return only its bound whole-stream consumer. */
	resolve: (
		request: Request,
		operation: 'wake' | 'claim' | 'ack'
	) => Promise<Feed>;
	recheck: (
		request: Request,
		feed: Feed,
		operation: 'wake' | 'claim' | 'ack'
	) => Promise<boolean>;
	intervalMs?: number;
};
const headers = {
	'cache-control': 'private, no-store',
	'x-content-type-options': 'nosniff'
};
async function bounded<T>(fn: () => Promise<T>) {
	let timer: ReturnType<typeof setTimeout> | undefined;
	try {
		return await Promise.race([
			fn(),
			new Promise<never>((_, reject) => {
				timer = setTimeout(() => reject(Error('CDC timeout')), 5000);
			})
		]);
	} finally {
		clearTimeout(timer);
	}
}
/** Mount on one host-defined route. Never use GET to claim a batch. */
export function createCdcHandler({
	resolve,
	recheck,
	intervalMs = 1000
}: CdcHttpOptions) {
	if (
		!Number.isSafeInteger(intervalMs) ||
		intervalMs < 100 ||
		intervalMs > 30000
	)
		throw Error('Invalid CDC wake interval');
	return async (request: Request) => {
		const status = (code: number) =>
			new Response(null, { status: code, headers });
		const op =
			request.method === 'GET'
				? 'wake'
				: request.method === 'POST'
					? request.headers.get('x-sync-operation')
					: null;
		if (
			(op !== 'wake' && op !== 'claim' && op !== 'ack') ||
			(op === 'wake' && request.method !== 'GET')
		)
			return status(405);
		try {
			const feed = await bounded(() => resolve(request, op));
			const live = async () => {
				if (
					request.signal.aborted ||
					(await bounded(() => recheck(request, feed, op))) !==
						true ||
					request.signal.aborted
				)
					throw Error('Denied');
			};
			await live();
			if (op === 'ack') {
				const id = request.headers.get('x-sync-attempt'),
					seq = request.headers.get('x-sync-sequence');
				if (
					!id ||
					id.length > 128 ||
					!seq ||
					!/^[1-9][0-9]{0,15}$/.test(seq)
				)
					return status(400);
				await bounded(() => feed.acknowledge(id, Number(seq)));
				return status(204);
			}
			if (op === 'claim') {
				const claim = await bounded(() => feed.claim());
				await live();
				if (!claim) return status(204);
				return Response.json(
					{ attempt: claim.attempt, batch: claim.batch },
					{ headers }
				);
			}
			const encoder = new TextEncoder();
			let closed = false,
				timer: ReturnType<typeof setTimeout> | undefined;
			let finish = () => {};
			const stream = new ReadableStream<Uint8Array>({
				start(controller) {
					finish = () => {
						if (closed) return;
						closed = true;
						clearTimeout(timer);
						request.signal.removeEventListener('abort', finish);
						try {
							controller.close();
						} catch {}
					};
					request.signal.addEventListener('abort', finish, {
						once: true
					});
					const tick = async () => {
						try {
							if (closed) return;
							await live();
							const pending = await bounded(() =>
								feed.available()
							);
							await live();
							if (closed) return;
							if ((controller.desiredSize ?? 0) > 0)
								controller.enqueue(
									encoder.encode(
										pending
											? 'event: wake\ndata: {}\n\n'
											: ': ping\n\n'
									)
								);
							timer = setTimeout(() => void tick(), intervalMs);
						} catch {
							finish();
						}
					};
					void tick();
				},
				cancel() {
					finish();
				}
			});
			return new Response(stream, {
				headers: {
					...headers,
					'content-type': 'text/event-stream',
					'x-accel-buffering': 'no'
				}
			});
		} catch {
			return status(403);
		}
	};
}
