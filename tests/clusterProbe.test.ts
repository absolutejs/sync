import { test, expect } from 'bun:test';
import { createSyncEngine } from '../src/engine/syncEngine';
import {
	createInMemoryClusterBus,
	type ClusterMessage
} from '../src/engine/cluster';
const make = (instanceId: string, respondToClusterProbes = true) =>
	createSyncEngine({
		syntheticCluster: true,
		instanceId,
		respondToClusterProbes
	});
const plan = { expectedPeers: ['b'], timeoutMs: 30 };
test('probes count identities and never create row changes', async () => {
	const bus = createInMemoryClusterBus(),
		a = make('a'),
		b = make('b');
	const before = a.exportChangeLog();
	await a.connectCluster(bus);
	await b.connectCluster(bus);
	await make('disabled', false).connectCluster(bus);
	expect(await a.probeCluster(plan)).toMatchObject({
		outcome: 'complete',
		received: 1,
		remoteRuntimes: 0,
		unexpected: 0,
		duplicates: 0
	});
	await make('b').connectCluster(bus);
	await make('a').connectCluster(bus);
	await make('other').connectCluster(bus);
	expect(await a.probeCluster(plan)).toMatchObject({
		received: 1,
		unexpected: 1,
		duplicates: 2
	});
	expect(a.exportChangeLog().version).toBe(before.version);
});
test('cancellation, stale disconnects, transport failure and timeouts release the probe', async () => {
	const a = make('a'),
		bus = createInMemoryClusterBus();
	expect((await a.probeCluster(plan)).outcome).toBe('disconnected');
	const old = await a.connectCluster(bus);
	const stop = await a.connectCluster({
		...bus,
		publish: () => new Promise<void>(() => {})
	});
	await old();
	const active = a.probeCluster(plan);
	await expect(a.probeCluster(plan)).rejects.toThrow();
	expect((await active).outcome).toBe('timeout');
	const c = new AbortController();
	const cancelled = a.probeCluster({ ...plan, signal: c.signal });
	c.abort();
	expect((await cancelled).outcome).toBe('aborted');
	const disconnected = a.probeCluster(plan);
	await stop();
	expect((await disconnected).outcome).toBe('disconnected');
	await a.connectCluster({
		...bus,
		publish: async () => {
			throw Error('SECRET');
		}
	});
	expect((await a.probeCluster(plan)).outcome).toBe('publish-failed');
	for (const expectedPeers of [[], ['a'], ['b', 'b'], [' ']])
		await expect(a.probeCluster({ expectedPeers })).rejects.toThrow();
});
test('only correlated replies count and duplicate deliveries are idempotent', async () => {
	const a = make('a'),
		bus = createInMemoryClusterBus();
	let reply: ClusterMessage | undefined;
	await a.connectCluster({
		...bus,
		publish(message) {
			reply ??= {
				origin: 'b',
				changes: [],
				probe: {
					...message.probe!,
					sender: crypto.randomUUID(),
					runtime: crypto.randomUUID(),
					type: 'reply'
				}
			};
			bus.publish(reply);
			bus.publish(reply);
		}
	});
	expect(await a.probeCluster(plan)).toMatchObject({
		received: 1,
		remoteRuntimes: 1,
		duplicates: 0
	});
	expect((await a.probeCluster(plan)).received).toBe(0);
});
