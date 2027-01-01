// A response body can be cancelled without the originating request aborting
// (e.g. a local reader or a proxy). Release subscriptions on either path.
export const eventStream = (
	signal: AbortSignal,
	subscribe: (write: (frame: string) => void) => () => void,
	periodic: () => string,
	intervalMs: number
) => {
	const encoder = new TextEncoder();
	let cancelReader = () => {};
	return new ReadableStream<Uint8Array>({
		start(controller) {
			if (signal.aborted) {
				controller.close();
				return;
			}
			let closed = false;
			const write = (frame: string) => {
				if (!closed) controller.enqueue(encoder.encode(frame));
			};
			const unsubscribe = subscribe(write);
			const timer = setInterval(() => {
				// A pending frame already keeps the connection active.
				if ((controller.desiredSize ?? 0) > 0) write(periodic());
			}, intervalMs);
			const stop = (cancelled: boolean) => {
				if (closed) return;
				closed = true;
				clearInterval(timer);
				signal.removeEventListener('abort', abort);
				unsubscribe();
				if (controller.desiredSize !== null && !cancelled)
					controller.close();
			};
			const abort = () => stop(false);
			signal.addEventListener('abort', abort, { once: true });
			if (signal.aborted) abort();
			cancelReader = () => stop(true);
		},
		cancel() {
			cancelReader();
		}
	});
};
