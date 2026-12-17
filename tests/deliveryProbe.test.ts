import { expect, test } from 'bun:test';
import {
	probeSyncDelivery,
	type DeliveryProbeOptions
} from '../src/engine/deliveryProbe';
function fixture() {
	let row: { id: string } | null = null;
	const sockets: Socket[] = [];
	class Socket {
		closed = false;
		onmessage?: (event: { data: string }) => void;
		constructor() {
			sockets.push(this);
			queueMicrotask(() => this.frame({ type: 'snapshot', rows: [] }));
		}
		frame(data: unknown) {
			this.onmessage?.({ data: JSON.stringify(data) });
		}
		deliver(id: string) {
			this.frame({
				type: 'diff',
				added: [{ id }],
				changed: [],
				removed: []
			});
		}
		close() {
			this.closed = true;
		}
		send() {}
	}
	const target = {
		url: 'ws://localhost/PRIVATE_MARKER',
		webSocketImpl: Socket as unknown as typeof WebSocket
	};
	const options: DeliveryProbeOptions = {
		collection: 'PRIVATE_MARKER',
		targets: [target, target],
		timeoutMs: 100,
		read: async () => row,
		write: async (id) => {
			row = { id };
			for (const ws of sockets) {
				ws.deliver(id);
				ws.deliver(id);
			}
		},
		remove: async (id) => {
			if (row?.id === id) row = null;
		}
	};
	return { options, sockets };
}
test('counts each subscribed client once and confirms cleanup', async () => {
	const { options, sockets } = fixture();
	const report = await probeSyncDelivery(options);
	expect(report).toMatchObject({
		ready: 2,
		delivered: 2,
		committed: true,
		outcome: 'complete',
		cleanup: 'verified'
	});
	expect(sockets.every((s) => s.closed)).toBe(true);
	expect(JSON.stringify(report)).not.toContain('PRIVATE_MARKER');
});
test('a delivered row alone cannot establish commit visibility', async () => {
	const { options } = fixture();
	expect(
		await probeSyncDelivery({ ...options, read: async () => null })
	).toMatchObject({ outcome: 'read', committed: false, delivered: 2 });
});
test('unrelated and repeated frames cannot satisfy missing clients', async () => {
	const { options, sockets } = fixture();
	let row: { id: string } | null = null;
	const result = await probeSyncDelivery({
		...options,
		timeoutMs: 35,
		write: async (id) => {
			row = { id };
			sockets[0]!.deliver(id);
			sockets[0]!.deliver(id);
			sockets[1]!.deliver('different');
		},
		read: async () => row,
		remove: async () => {
			row = null;
		}
	});
	expect(result).toMatchObject({
		outcome: 'timeout',
		delivered: 1,
		committed: true,
		cleanup: 'verified'
	});
});
test('failed cleanup or write cannot pass, application errors stay private', async () => {
	const { options } = fixture();
	const fail = async () => {
		throw Error('PRIVATE_MARKER');
	};
	const result = await probeSyncDelivery({ ...options, remove: fail });
	expect(result.cleanup).toBe('unverified');
	expect(result.outcome).toBe('cleanup');
	expect(JSON.stringify(result)).not.toContain('PRIVATE_MARKER');
	expect(
		await probeSyncDelivery({ ...fixture().options, write: fail })
	).toMatchObject({ outcome: 'write', cleanup: 'verified' });
});
test('skip writes before readiness, after abort and on an existing ID', async () => {
	const { options } = fixture();
	let writes = 0;
	const write = async () => {
		writes++;
	};
	const aborted = AbortSignal.abort();
	expect(
		(await probeSyncDelivery({ ...options, write, signal: aborted }))
			.outcome
	).toBe('aborted');
	expect(
		(
			await probeSyncDelivery({
				...options,
				write,
				read: async (id) => ({ id })
			})
		).outcome
	).toBe('preflight');
	await expect(
		probeSyncDelivery({ ...options, write, targets: [] })
	).rejects.toThrow();
	expect(writes).toBe(0);
});
test('timed out writes are cleaned only after settling', async () => {
	const { options } = fixture();
	const events: string[] = [];
	let finish!: () => void;
	const result = await probeSyncDelivery({
		...options,
		timeoutMs: 30,
		write: () =>
			new Promise<void>((resolve) => {
				finish = () => {
					events.push('write');
					resolve();
				};
			}),
		remove: async () => {
			events.push('remove');
		}
	});
	expect(result).toMatchObject({ outcome: 'timeout', cleanup: 'unverified' });
	expect(events).toHaveLength(0);
	finish();
	await Bun.sleep(5);
	expect(events).toEqual(['write', 'remove']);
});
