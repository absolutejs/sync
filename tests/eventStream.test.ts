import { expect, test } from 'bun:test';
import { eventStream } from '../src/eventStream';

test('periodic updates do not queue behind unread data', async () => {
	const source = new AbortController();
	let generated = 0;
	let removed = 0;
	const stream = eventStream(
		source.signal,
		(write) => {
			write('first');
			write('second');
			return () => {
				removed++;
			};
		},
		() => String(++generated),
		2
	);
	const reader = stream.getReader();
	try {
		await Bun.sleep(20);
		expect(generated).toBe(0);
		const read = async () =>
			new TextDecoder().decode((await reader.read()).value);
		expect(await read()).toBe('first');
		expect(await read()).toBe('second');
		expect(await read()).toBe('1');
		await Bun.sleep(20);
		expect(generated).toBe(2);
	} finally {
		await reader.cancel();
		source.abort();
	}
	expect(removed).toBe(1);
});
