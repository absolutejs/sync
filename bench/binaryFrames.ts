// bun bench/binaryFrames.ts — complete WebSocket messages, no transport or I/O.
import { jsonSerializer } from '../src/serializer';

// Keep the previous binary path here so both implementations run in the same process.
const baseline = (frame: unknown) => {
	try {
		if (frame instanceof Uint8Array)
			return JSON.parse(new TextDecoder().decode(frame));
		if (frame instanceof ArrayBuffer)
			return JSON.parse(new TextDecoder().decode(new Uint8Array(frame)));
	} catch {
		return null;
	}
	throw new Error('expected a binary frame');
};
const median = (samples: number[]) => samples.toSorted((a, b) => a - b)[4]!;
for (const bytes of [128, 1024, 16384]) {
	const encoded = new TextEncoder().encode(
		JSON.stringify({ id: 17, text: '🌱'.repeat(bytes / 4 - 5) + '!' })
	);
	for (const input of [encoded, encoded.buffer]) {
		const count = Math.max(2000, Math.floor(16_000_000 / bytes));
		const run = (decode: (frame: typeof input) => unknown) => {
			const start = Bun.nanoseconds();
			let sum = 0;
			for (let n = 0; n < count; n++)
				sum += (decode(input) as { id: number }).id;
			if (sum !== 17 * count) throw new Error('incorrect frame');
			return (Bun.nanoseconds() - start) / count;
		};
		const samples: number[][] = [[], []];
		const methods = [baseline, jsonSerializer.decode];
		for (let round = 0; round < 10; round++) {
			for (const i of round % 2 ? [1, 0] : [0, 1]) {
				const ns = run(methods[i]!);
				if (round) samples[i]!.push(ns);
			}
		}
		console.log(
			JSON.stringify({
				runtime: Bun.version,
				revision: Bun.revision,
				bytes: input.byteLength,
				kind: input.constructor.name,
				count,
				medianNs: samples.map(median),
				samples
			})
		);
	}
}
