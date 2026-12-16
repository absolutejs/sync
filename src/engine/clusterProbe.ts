import type { ClusterBus, ClusterMessage } from './cluster';

export type ClusterProbeOptions = {
	/** Exact peer identities, excluding this engine. */
	expectedPeers: readonly string[];
	timeoutMs?: number;
	signal?: AbortSignal;
};
type Outcome =
	| 'complete'
	| 'disconnected'
	| 'publish-failed'
	| 'timeout'
	| 'overflow'
	| 'aborted';
export type ClusterProbeReport = {
	contract: 1;
	kind: 'replica-roundtrip';
	package: '@absolutejs/sync';
	observedAt: number;
	expected: number;
	received: number;
	remoteRuntimes: number;
	unexpected: number;
	duplicates: number;
	outcome: Outcome;
};
const valid = (s: unknown): s is string =>
	typeof s === 'string' && s.trim().length > 0 && s.length <= 256;
const token = (s: unknown) =>
	typeof s === 'string' && /^[0-9a-f-]{36}$/.test(s);
const limit = 256;
// Share the marker even when a runtime loads two copies of the package.
const key = Symbol.for('@absolutejs/sync/diagnostics/runtime');
const runtime = () =>
	((globalThis as typeof globalThis & { [key]?: string })[key] ??=
		crypto.randomUUID());

// One listener per engine connection. Control traffic always carries an empty
// batch, so older engines safely ignore it. Never echo application payloads.
export function clusterDiagnostics(origin: string, respond: boolean) {
	let session: string | undefined;
	let bus: ClusterBus | undefined;
	let pending:
		| {
				id: string;
				finish: (reason: Outcome) => void;
				accept: (sender: string, peer: string, realm: string) => void;
		  }
		| undefined;
	const recent = new Map<string, number>();
	function disconnect() {
		bus = undefined;
		pending?.finish('disconnected');
		recent.clear();
	}
	function receive(message: ClusterMessage) {
		const frame = message.probe;
		if (
			!frame ||
			!bus ||
			!Array.isArray(message.changes) ||
			message.changes.length !== 0 ||
			!token(frame.id) ||
			!token(frame.sender) ||
			!token(frame.runtime) ||
			!valid(message.origin) ||
			frame.sender === session
		)
			return;
		if (frame.type === 'reply') {
			if (pending?.id === frame.id)
				pending.accept(frame.sender, message.origin, frame.runtime);
			return;
		}
		if (!respond || frame.type !== 'request' || !valid(origin)) return;
		const now = Date.now();
		for (const [key, at] of recent)
			if (now - at >= 1000) recent.delete(key);
		if (recent.size >= 16 || recent.has(frame.id)) return;
		recent.set(frame.id, now);
		const connection = bus;
		try {
			void Promise.resolve(
				connection.publish({
					origin,
					changes: [],
					probe: {
						type: 'reply',
						id: frame.id,
						runtime: runtime(),
						sender: (session ??= crypto.randomUUID())
					}
				})
			).catch(() => {});
		} catch {
			/* A diagnostic response must never interrupt the change feed. */
		}
	}
	async function probe({
		expectedPeers,
		timeoutMs = 1500,
		signal
	}: ClusterProbeOptions): Promise<ClusterProbeReport> {
		if (
			!valid(origin) ||
			!Array.isArray(expectedPeers) ||
			!expectedPeers.length ||
			expectedPeers.length > limit ||
			!Number.isInteger(timeoutMs) ||
			timeoutMs < 1 ||
			timeoutMs > 30000
		)
			throw new RangeError(
				'Use 1–256 expected peers and a 1–30000 ms window'
			);
		const expected = new Set(expectedPeers);
		if (
			expected.size !== expectedPeers.length ||
			expected.has(origin) ||
			[...expected].some((x) => !valid(x))
		)
			throw new RangeError(
				'Use distinct nonblank peer IDs excluding this engine'
			);
		if (pending) throw new Error('A cluster probe is already running');
		const id = crypto.randomUUID();
		const remote = new Set<string>();
		const senders = new Set<string>(),
			identities = new Set<string>([origin]);
		let received = 0,
			unexpected = 0,
			duplicates = 0,
			published = false;
		return new Promise((resolve) => {
			const abort = () => finish('aborted');
			const timer = setTimeout(
				() => finish(published ? 'complete' : 'timeout'),
				timeoutMs
			);
			function finish(outcome: Outcome) {
				if (pending?.id !== id) return;
				pending = undefined;
				clearTimeout(timer);
				signal?.removeEventListener('abort', abort);
				resolve({
					contract: 1,
					kind: 'replica-roundtrip',
					package: '@absolutejs/sync',
					observedAt: Date.now(),
					outcome,
					expected: expected.size,
					received,
					remoteRuntimes: remote.size,
					unexpected,
					duplicates
				});
			}
			pending = {
				id,
				finish,
				accept(sender, peer, realm) {
					if (senders.has(sender)) return;
					if (senders.size >= limit) return finish('overflow');
					senders.add(sender);
					if (identities.has(peer)) duplicates++;
					else if (expected.has(peer)) {
						received++;
						if (realm !== runtime()) remote.add(realm);
					} else unexpected++;
					identities.add(peer);
				}
			};
			if (signal?.aborted) return abort();
			if (!bus) return finish('disconnected');
			signal?.addEventListener('abort', abort, { once: true });
			// Keep the whole observation window open to catch late duplicates and extras.
			try {
				void Promise.resolve(
					bus.publish({
						origin,
						changes: [],
						probe: {
							type: 'request',
							id,
							runtime: runtime(),
							sender: (session ??= crypto.randomUUID())
						}
					})
				).then(
					() => {
						published = true;
					},
					() => finish('publish-failed')
				);
			} catch {
				finish('publish-failed');
			}
		});
	}
	return {
		probe,
		disconnect,
		receive,
		connect(connection: ClusterBus) {
			disconnect();
			bus = connection;
		}
	};
}
