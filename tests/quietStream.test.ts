import { expect, test } from 'bun:test';
import { createReactiveHub, sync } from '../src';

test('a quiet stream outlives the idle timeout of a default Bun server', async () => {
	const hub = createReactiveHub();
	const server = Bun.serve({ fetch: sync({ hub }).fetch, port: 0 });
	try {
		const response = await fetch(
			new URL('/sync?topics=orders', server.url)
		);
		const reader = response.body!.getReader();
		const decoder = new TextDecoder();
		let text = '';
		const read = async () => {
			for (;;) {
				const { done, value } = await reader.read();
				if (done) return;
				text += decoder.decode(value);
			}
		};
		read().catch(() => undefined);
		await Bun.sleep(14_000);
		hub.publish('orders');
		await Bun.sleep(100);
		expect(text).toContain('"topic":"orders"');
		await reader.cancel();
	} finally {
		await server.stop(true);
	}
}, 20_000);
