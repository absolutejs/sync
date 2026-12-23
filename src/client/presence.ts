import type { PresenceMember } from '../engine/presence';
import { jsonSerializer, type FrameSerializer } from '../serializer';
import { createReconnectBackoff } from './reconnectBackoff';

export type { PresenceMember } from '../engine/presence';

export type PresenceClientOptions<S> = {
	sessionKey?: string;
	/** WebSocket URL of the {@link syncSocket} endpoint (e.g. `ws://host/sync/ws`). */
	url: string;
	/** Presence room to join (e.g. a document id or channel). */
	room: string;
	/** This member's initial state (e.g. `{ name, typing: false }`). */
	state: S;
	/** Stable id for this member; defaults to a random one per client. */
	memberId?: string;
	/** WebSocket implementation; defaults to the global one. */
	webSocketImpl?: typeof WebSocket;
	/** Initial reconnect backoff (ms); doubles per attempt. Defaults to 500. */
	reconnectMs?: number;
	/** Max reconnect backoff (ms). Defaults to 10000. */
	maxReconnectMs?: number;
	/**
	 * Wire-format serializer (1.16.0). Defaults to `jsonSerializer`. MUST
	 * match the server's `syncSocket` serializer.
	 */
	serializer?: FrameSerializer;
};

export type PresenceClient<S> = {
	/** This member's id. */
	id: string;
	/** Current members in the room (including this one). */
	get: () => PresenceMember<S>[];
	/** Subscribe to member changes; returns an unsubscribe. */
	subscribe: (listener: (members: PresenceMember<S>[]) => void) => () => void;
	/** Update this member's own state (e.g. set `typing: true`). */
	set: (state: S) => void;
	/** Leave the room and close the socket. */
	close: () => void;
};

/**
 * Browser client for {@link createPresenceHub} presence: join a room, see who's
 * present (and their state — typing, cursor…), and publish your own. Opens its
 * own small socket to the sync endpoint and re-joins on reconnect.
 * Framework-agnostic (`get` + `subscribe`, ready for `useSyncExternalStore`).
 */
export const createPresence = <S>(
	options: PresenceClientOptions<S>
): PresenceClient<S> => {
	const reconnectMs = options.reconnectMs ?? 500;
	const maxReconnectMs = options.maxReconnectMs ?? 10_000;
	const serializer: FrameSerializer = options.serializer ?? jsonSerializer;
	const Impl = options.webSocketImpl ?? globalThis.WebSocket;
	if (!Impl) {
		throw new Error(
			'createPresence requires WebSocket. Run in a browser or pass webSocketImpl.'
		);
	}
	const id =
		options.memberId ??
		globalThis.crypto?.randomUUID?.() ??
		`m${Math.random()}`;

	const members = new Map<string, S>();
	let state = options.state;
	let snapshot: PresenceMember<S>[] = [];
	const listeners = new Set<(members: PresenceMember<S>[]) => void>();

	const emit = () => {
		snapshot = [...members].map(([memberId, memberState]) => ({
			id: memberId,
			state: memberState
		}));
		for (const listener of listeners) {
			listener(snapshot);
		}
	};

	let socket: WebSocket | undefined;
	let connected = false;
	let closed = false;
	const reconnectBackoff = createReconnectBackoff(
		reconnectMs,
		maxReconnectMs
	);
	let reconnectTimer: ReturnType<typeof setTimeout> | undefined;

	const send = (frame: unknown) => {
		if (connected) {
			// Presence sends are presence-* ClientFrames; the serializer
			// validates structurally on encode.
			socket?.send(
				serializer.encodeClient(
					(options.sessionKey === undefined
						? frame
						: {
								type: 'managed',
								sessionKey: options.sessionKey,
								frame
							}) as Parameters<FrameSerializer['encodeClient']>[0]
				) as string
			);
		}
	};

	const connect = () => {
		if (closed) {
			return;
		}
		const ws = new Impl(options.url);
		socket = ws;
		ws.onopen = () => {
			connected = true;
			if (ws !== socket || closed) return;
			send({
				type: 'presence-join',
				room: options.room,
				memberId: id,
				state
			});
		};
		ws.onmessage = (event) => {
			let frame: {
				type?: string;
				room?: string;
				joined?: PresenceMember<S>[];
				updated?: PresenceMember<S>[];
				left?: string[];
			};
			const decoded = serializer.decode(event.data);
			if (decoded === null || typeof decoded !== 'object') {
				return;
			}
			if (closed || ws !== socket) return;
			if (
				options.sessionKey !== undefined &&
				Reflect.get(decoded, 'sessionKey') !== options.sessionKey
			) {
				closed = true;
				members.clear();
				emit();
				ws.close();
				return;
			}
			frame = decoded as typeof frame;
			if (frame.type !== 'presence' || frame.room !== options.room) {
				return;
			}
			reconnectBackoff.markHealthy();
			for (const member of frame.joined ?? []) {
				members.set(member.id, member.state);
			}
			for (const member of frame.updated ?? []) {
				members.set(member.id, member.state);
			}
			for (const memberId of frame.left ?? []) {
				members.delete(memberId);
			}
			emit();
		};
		ws.onclose = (event) => {
			if (ws !== socket) return;
			if (options.sessionKey !== undefined) {
				members.clear();
				emit();
				if (event?.code === 4401) closed = true;
			}
			connected = false;
			if (closed || reconnectMs <= 0) {
				return;
			}
			const delay = reconnectBackoff.nextDelay();
			reconnectTimer = setTimeout(connect, delay);
		};
	};

	connect();

	return {
		id,
		get: () => snapshot,
		subscribe: (listener) => {
			listeners.add(listener);
			listener(snapshot);

			return () => {
				listeners.delete(listener);
			};
		},
		set: (next) => {
			state = next;
			send({ type: 'presence-set', room: options.room, state: next });
		},
		close: () => {
			closed = true;
			if (reconnectTimer !== undefined) {
				clearTimeout(reconnectTimer);
			}
			send({ type: 'presence-leave', room: options.room });
			socket?.close();
			members.clear();
			snapshot = [];
		}
	};
};
