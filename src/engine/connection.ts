import type { PresenceHandle, PresenceHub } from './presence';
import type { Subscription, SyncEngine } from './syncEngine';
import type { FrameSerializer } from '../serializer';
import { jsonSerializer } from '../serializer';
import { toSyncMutationRejection } from '../reconciliation';

import type { ClientFrame, FrameDiff, ServerFrame } from './frames';
export type { ClientFrame, FrameDiff, ServerFrame } from './frames';

export type SyncConnectionOptions = {
	engine: SyncEngine;
	/** Resolved auth context for this connection; passed to every subscribe. */
	ctx: unknown;
	/**
	 * Send a frame to the client (the transport serializes it). May return
	 * a number — by convention `-1` signals transport-layer backpressure (the
	 * value Bun's `ws.send()` returns when the WS buffer is full). The
	 * connection tracks consecutive `-1` returns and surfaces them via
	 * `connection.stats().slowSendsRecent`. Legacy `void`-returning sends
	 * keep working unchanged.
	 *
	 * NOTE: 1.16.0 — `send` receives the typed `ServerFrame`. The connection
	 * does NOT pre-serialize; the WS adapter (`syncSocket`) wraps `send` to
	 * call `serializer.encodeServer(frame)` before `ws.send(...)`. This keeps
	 * the connection layer transport-agnostic.
	 */
	send: (frame: ServerFrame) => void | number;
	terminate?: () => void;
	/** Optional presence hub; enables the `presence-*` frames (see createPresenceHub). */
	presence?: PresenceHub;
	/**
	 * Wire-format serializer (1.16.0). Defaults to `jsonSerializer` —
	 * the historical JSON-over-WS behavior. Both ends of the connection
	 * MUST use the same serializer; pair this option with the matching
	 * client-side `serializer` to opt into binary frames.
	 */
	serializer?: FrameSerializer;
};

/**
 * Connection-level operational counters surfaced via {@link SyncConnection.stats}.
 * Pair with the WS adapter's own backpressure signal for end-to-end slow-client
 * detection.
 */
export type SyncConnectionStats = {
	/** Active subscriptions on this connection. */
	subscriptionCount: number;
	/** Active presence-room memberships on this connection. */
	presenceRoomCount: number;
	/** Frames successfully sent (non-backpressure return) since the connection opened. */
	framesSent: number;
	/** Consecutive `-1` (backpressure) returns from `send` since the last successful send. */
	slowSendsRecent: number;
};

export type SyncConnection = {
	/** Handle one client frame (a parsed object or a raw JSON string). */
	handle: (raw: unknown) => Promise<void>;
	/** Tear down every subscription on this connection (call on socket close). */
	close: () => void;
	/**
	 * Point-in-time connection counters — subscription count, frames sent, and
	 * how many consecutive `send` calls came back with the transport's backpressure
	 * signal. Cheap; safe to call from a metering loop.
	 *
	 * Added in 1.14.0.
	 */
	stats: () => SyncConnectionStats;
};

const parseFrame = (
	raw: unknown,
	serializer: FrameSerializer
): ClientFrame | undefined => {
	// 1.16.0: hand off the wire decode to the serializer (default JSON).
	// The shape validation below is identical regardless of wire format —
	// the serializer just produces an object, we walk it for type safety.
	let value: unknown = raw;
	if (
		typeof value === 'string' ||
		value instanceof Uint8Array ||
		value instanceof ArrayBuffer
	) {
		value = serializer.decode(raw);
		if (value === null) return undefined;
	}
	if (typeof value !== 'object' || value === null) {
		return undefined;
	}
	const frame = value as {
		type?: unknown;
		ticket?: unknown;
		id?: unknown;
		collection?: unknown;
		params?: unknown;
		since?: unknown;
		mutationId?: unknown;
		operationId?: unknown;
		name?: unknown;
		args?: unknown;
		room?: unknown;
		memberId?: unknown;
		state?: unknown;
	};
	if (frame.type === 'authenticate') {
		return typeof frame.ticket === 'string'
			? { type: 'authenticate', ticket: frame.ticket }
			: undefined;
	}
	if (frame.type === 'subscribe') {
		// 1.17.0+: `since` accepts a number (legacy local-version) OR an
		// opaque cursor string. Drop anything else.
		const since =
			typeof frame.since === 'number' || typeof frame.since === 'string'
				? frame.since
				: undefined;
		return typeof frame.id === 'string' &&
			typeof frame.collection === 'string'
			? {
					type: 'subscribe',
					id: frame.id,
					collection: frame.collection,
					params: frame.params,
					since
				}
			: undefined;
	}
	if (frame.type === 'unsubscribe') {
		return typeof frame.id === 'string'
			? { type: 'unsubscribe', id: frame.id }
			: undefined;
	}
	if (frame.type === 'mutate') {
		return typeof frame.mutationId === 'number' &&
			typeof frame.name === 'string' &&
			(frame.operationId === undefined ||
				(typeof frame.operationId === 'string' &&
					frame.operationId.length > 0))
			? {
					type: 'mutate',
					mutationId: frame.mutationId,
					name: frame.name,
					args: frame.args,
					operationId: frame.operationId as string | undefined
				}
			: undefined;
	}
	if (frame.type === 'presence-join') {
		return typeof frame.room === 'string' &&
			typeof frame.memberId === 'string'
			? {
					type: 'presence-join',
					room: frame.room,
					memberId: frame.memberId,
					state: frame.state
				}
			: undefined;
	}
	if (frame.type === 'presence-set') {
		return typeof frame.room === 'string'
			? { type: 'presence-set', room: frame.room, state: frame.state }
			: undefined;
	}
	if (frame.type === 'presence-leave') {
		return typeof frame.room === 'string'
			? { type: 'presence-leave', room: frame.room }
			: undefined;
	}
	return undefined;
};

/**
 * The per-connection protocol handler — transport-agnostic glue between a single
 * client socket and the {@link SyncEngine}. It owns that connection's
 * subscriptions: a `subscribe` frame authorizes + hydrates and replies with a
 * `snapshot`, then streams `diff` frames; `unsubscribe`/`close` release views.
 *
 * Pure (no WebSocket import) so it can be unit-tested with a fake `send`; the
 * Elysia `syncSocket` plugin is the thin adapter that feeds it socket events.
 */
export const createSyncConnection = ({
	engine,
	ctx,
	send: rawSend,
	terminate,
	presence,
	serializer = jsonSerializer
}: SyncConnectionOptions): SyncConnection => {
	const subscriptions = new Map<string, Subscription<unknown>>();
	const subscriptionOwners = new Map<string, symbol>();
	let closed = false;
	// This connection's presence memberships (one per room), torn down on close.
	const presenceRooms = new Map<string, PresenceHandle<unknown>>();

	// 1.14.0: track transport-layer backpressure. `send` may return -1 (Bun's
	// WS backpressure signal) — accumulate consecutive `-1`s so the host can
	// detect a slow client; reset to 0 on any non-backpressure return.
	let framesSent = 0;
	let slowSendsRecent = 0;
	let activeKey: string | undefined;
	let sending = Promise.resolve();
	let unwatch: (() => void) | undefined;
	const reads = new Map<string, { collection: string; params: unknown }>();
	const end = () => {
		if (closed) return;
		try {
			deliver({ type: 'error', message: 'Sync session ended' });
		} finally {
			close();
			terminate?.();
		}
	};
	const current = async (key: string) => {
		await engine.verifySession(ctx, key);
		await Promise.all(
			[...presenceRooms.keys()].map((room) =>
				engine.verifySession(ctx, key, { type: 'presence-read', room })
			)
		);
	};

	const send = (frame: ServerFrame, operation?: unknown) => {
		const key = activeKey;
		if (key === undefined) return deliver(frame);
		const ids =
			frame.type === 'frame'
				? frame.diffs.map((d) => d.id)
				: frame.type === 'diff' || frame.type === 'snapshot'
					? [frame.id]
					: [];
		const owners = ids.map((id) => subscriptionOwners.get(id));
		const room =
			frame.type === 'presence'
				? presenceRooms.get(frame.room)
				: undefined;
		const stale = () =>
			closed ||
			ids.some((id, i) => owners[i] !== subscriptionOwners.get(id)) ||
			(frame.type === 'presence' &&
				room !== presenceRooms.get(frame.room));
		sending = sending
			.then(async () => {
				if (stale()) return;
				try {
					await Promise.all(
						ids.map(async (id) => {
							const read = reads.get(id);
							if (read)
								await engine.verifyRead(
									read.collection,
									read.params,
									ctx,
									key
								);
						})
					);
					if (operation)
						await engine.verifySession(ctx, key, operation);
					await current(key);
					if (!stale())
						deliver({ ...frame, sessionKey: key } as ServerFrame);
				} catch {
					end();
				}
			})
			.catch(() => close());
	};
	const deliver = (frame: ServerFrame) => {
		if (closed) return;
		const ret = rawSend(frame);
		if (ret === -1) {
			slowSendsRecent += 1;
		} else {
			framesSent += 1;
			slowSendsRecent = 0;
		}
	};

	// Diffs from one atomic batch (a mutation, or a single applyChange) arrive via
	// onDiff synchronously and share a version. Buffer them and flush as one
	// message: a lone diff stays a plain `diff` (so single-collection clients are
	// unchanged); several become one `frame` the client applies atomically.
	let pending: FrameDiff[] = [];
	let pendingVersion: number | undefined;
	// 1.18.0: the cursor that came alongside the in-flight diff batch. We
	// forward it on the wire so clients can resume across cluster shards.
	let pendingCursor: string | undefined;
	let flushScheduled = false;

	const flush = () => {
		if (pending.length === 0) {
			return;
		}
		const diffs = pending;
		const version = pendingVersion;
		const cursor = pendingCursor;
		pending = [];
		pendingVersion = undefined;
		pendingCursor = undefined;
		if (diffs.length === 1) {
			const only = diffs[0]!;
			send({
				type: 'diff',
				id: only.id,
				added: only.added,
				removed: only.removed,
				changed: only.changed,
				version,
				cursor
			});
		} else {
			send({ type: 'frame', diffs, version, cursor });
		}
	};

	const scheduleFlush = () => {
		if (flushScheduled) {
			return;
		}
		flushScheduled = true;
		queueMicrotask(() => {
			flushScheduled = false;
			flush();
		});
	};

	const bufferDiff = (
		diff: FrameDiff,
		diffVersion: number,
		cursor?: string
	) => {
		if (closed) return;
		// A new version means a new batch — flush the previous one first.
		if (pending.length > 0 && pendingVersion !== diffVersion) {
			flush();
		}
		pending.push(diff);
		pendingVersion = diffVersion;
		// Cursor for the in-flight batch — same cursor for every diff sharing
		// `diffVersion` (the engine emits them with one currentCursor() call).
		if (cursor !== undefined) pendingCursor = cursor;
		scheduleFlush();
	};

	const handle = async (raw: unknown) => {
		if (closed) return;
		const packet =
			typeof raw === 'string' ||
			raw instanceof Uint8Array ||
			raw instanceof ArrayBuffer
				? serializer.decode(raw)
				: raw;
		const envelope = packet as
			| { type?: unknown; sessionKey?: unknown; frame?: unknown }
			| undefined;
		const managed = envelope?.type === 'managed';
		const frame = parseFrame(managed ? envelope.frame : packet, serializer);
		if (managed && typeof envelope.sessionKey !== 'string') {
			if (engine.managedSessions) return end();
			deliver({ type: 'error', message: 'Invalid session' });
			return;
		}
		const sessionKey = managed
			? (envelope.sessionKey as string)
			: undefined;
		if (
			engine.managedSessions ||
			managed ||
			frame?.type === 'mutate' ||
			frame?.type === 'subscribe'
		) {
			try {
				if (activeKey !== undefined && activeKey !== sessionKey)
					throw Error();
				if (engine.managedSessions || managed)
					await engine.verifySession(
						ctx,
						sessionKey,
						frame ?? { type: 'invalid' }
					);
				if (closed) return;
				if (activeKey !== undefined && activeKey !== sessionKey)
					throw Error();
				activeKey = sessionKey;
				if (sessionKey !== undefined && !unwatch)
					unwatch = engine.watchSession(
						sessionKey,
						() => current(sessionKey),
						end
					);
			} catch {
				end();
				return;
			}
		}
		if (frame === undefined) {
			send({ type: 'error', message: 'Malformed sync frame' });
			return;
		}

		// Authentication frames belong to the socket adapter and are consumed
		// before a frame reaches a core Sync connection.
		if (frame.type === 'authenticate') {
			send({ type: 'error', message: 'Unexpected authentication frame' });
			return;
		}

		if (frame.type === 'mutate') {
			try {
				const result = await engine.runMutation(
					frame.name,
					frame.args,
					ctx,
					{ operationId: frame.operationId, sessionKey }
				);
				// The mutation's diffs were buffered during runMutation; flush them
				// (as one frame) before the ack so the ack always arrives after.
				flush();
				send(
					{
						type: 'ack',
						mutationId: frame.mutationId,
						operationId: frame.operationId,
						result
					},
					frame
				);
			} catch (error) {
				const rejection = toSyncMutationRejection(error);
				send({
					type: 'reject',
					mutationId: frame.mutationId,
					operationId: frame.operationId,
					message: rejection.message,
					rejection
				});
			}
			return;
		}

		if (frame.type === 'unsubscribe') {
			reads.delete(frame.id);
			subscriptionOwners.delete(frame.id);
			pending = pending.filter((diff) => diff.id !== frame.id);
			subscriptions.get(frame.id)?.unsubscribe();
			subscriptions.delete(frame.id);
			return;
		}

		if (frame.type === 'presence-join') {
			if (presence === undefined) {
				send({ type: 'error', message: 'Presence is not enabled' });
				return;
			}
			// A re-join replaces the prior membership for this room.
			presenceRooms.get(frame.room)?.leave();
			const handle = presence.join(
				frame.room,
				frame.memberId,
				frame.state,
				(diff) => {
					send({
						type: 'presence',
						room: frame.room,
						joined: diff.joined,
						updated: diff.updated,
						left: diff.left
					});
				}
			);
			presenceRooms.set(frame.room, handle);
			// Initial snapshot to the joiner (peers got a `joined` diff instead).
			send({
				type: 'presence',
				room: frame.room,
				joined: handle.members,
				updated: [],
				left: []
			});
			return;
		}

		if (frame.type === 'presence-set') {
			presenceRooms.get(frame.room)?.set(frame.state);
			return;
		}

		if (frame.type === 'presence-leave') {
			presenceRooms.get(frame.room)?.leave();
			presenceRooms.delete(frame.room);
			return;
		}

		if (subscriptionOwners.has(frame.id)) {
			send({
				type: 'error',
				id: frame.id,
				message: `Subscription id "${frame.id}" already in use`
			});
			return;
		}

		const owner = Symbol(frame.id);
		subscriptionOwners.set(frame.id, owner);
		reads.set(frame.id, {
			collection: frame.collection,
			params: frame.params
		});
		const ownsSubscription = () =>
			!closed && subscriptionOwners.get(frame.id) === owner;
		try {
			const subscription = await engine.subscribe({
				sessionKey,
				collection: frame.collection,
				params: frame.params,
				ctx,
				since: frame.since,
				onReactiveEnd: (version, cursor) => {
					if (activeKey !== undefined && ownsSubscription())
						return end();
					if (!ownsSubscription()) return;
					subscriptionOwners.delete(frame.id);
					subscriptions.delete(frame.id);
					pending = pending.filter((d) => d.id !== frame.id);
					send({
						type: 'snapshot',
						id: frame.id,
						rows: [],
						version,
						cursor
					});
					send({
						type: 'error',
						id: frame.id,
						message: 'Reactive subscription ended'
					});
				},
				onDiff: (diff, diffVersion, cursor) => {
					if (!ownsSubscription()) return;
					bufferDiff(
						{
							id: frame.id,
							added: diff.added,
							removed: diff.removed,
							changed: diff.changed
						},
						diffVersion,
						cursor
					);
				}
			});
			if (!ownsSubscription()) {
				subscription.unsubscribe();
				return;
			}
			subscriptions.set(frame.id, subscription);
			// No await between subscribe resolving and this send, so the initial
			// reply always precedes any diff for this subscription.
			if (subscription.catchup !== undefined) {
				// Resumed: a catch-up diff applied on top of the client's set.
				send({
					type: 'diff',
					id: frame.id,
					added: subscription.catchup.added,
					removed: subscription.catchup.removed,
					changed: subscription.catchup.changed,
					version: subscription.version,
					cursor: subscription.cursor
				});
			} else {
				send({
					type: 'snapshot',
					id: frame.id,
					rows: subscription.initial,
					version: subscription.version,
					cursor: subscription.cursor
				});
			}
		} catch (error) {
			if (!ownsSubscription()) return;
			subscriptionOwners.delete(frame.id);
			reads.delete(frame.id);
			if (engine.managedSessions) return end();
			send({
				type: 'error',
				id: frame.id,
				message: error instanceof Error ? error.message : String(error)
			});
		}
	};

	const close = () => {
		if (closed) return;
		closed = true;
		unwatch?.();
		reads.clear();
		subscriptionOwners.clear();
		pending = [];
		pendingVersion = undefined;
		pendingCursor = undefined;
		for (const subscription of subscriptions.values()) {
			subscription.unsubscribe();
		}
		subscriptions.clear();
		// Drop this connection's presence so peers see it leave (auto-cleanup).
		for (const handle of presenceRooms.values()) {
			handle.leave();
		}
		presenceRooms.clear();
	};

	const stats = (): SyncConnectionStats => ({
		framesSent,
		presenceRoomCount: presenceRooms.size,
		slowSendsRecent,
		subscriptionCount: subscriptions.size
	});

	return { close, handle, stats };
};
