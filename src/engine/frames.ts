import type { PresenceMember } from './presence';
import type { SyncMutationRejection } from '../reconciliation';

/**
 * Wire protocol for the sync-engine WebSocket. One connection multiplexes many
 * collection subscriptions, each tagged with a client-chosen `id`.
 */

/** Client → server. */
export type ClientFrame =
	| { type: 'authenticate'; ticket: string }
	| {
			type: 'subscribe';
			id: string;
			collection: string;
			params?: unknown;
			/**
			 * Resume from a point already applied (catch-up instead of snapshot).
			 *
			 * Accepts either:
			 *  - `number` (pre-1.18 legacy) — the version of THIS engine instance.
			 *  - `string` (1.17.0+ cursor) — an opaque cross-instance resume
			 *    cursor returned by the server on prior snapshot/diff/frame.
			 *    The client round-trips it unmodified.
			 */
			since?: number | string;
	  }
	| { type: 'unsubscribe'; id: string }
	| {
			type: 'mutate';
			mutationId: number;
			name: string;
			args?: unknown;
			/** Stable across reconnect/restart; enables atomic receipt replay. */
			operationId?: string;
	  }
	| { type: 'presence-join'; room: string; memberId: string; state: unknown }
	| { type: 'presence-set'; room: string; state: unknown }
	| { type: 'presence-leave'; room: string };

/** One subscription's delta within a {@link ServerFrame} `frame`. */
export type FrameDiff<T = unknown> = {
	id: string;
	added: T[];
	removed: T[];
	changed: T[];
};

/**
 * Server → client. `version` is THIS engine's local change-feed watermark.
 * `cursor` (1.17.0+) is an opaque cross-instance resume cursor — round-trip
 * it on `subscribe.since` to resume across cluster shards.
 */
export type ServerFrame<T = unknown> = { sessionKey?: string } & (
	| {
			type: 'snapshot';
			id: string;
			rows: T[];
			version?: number;
			cursor?: string;
	  }
	| {
			type: 'diff';
			id: string;
			added: T[];
			removed: T[];
			changed: T[];
			version?: number;
			cursor?: string;
	  }
	| {
			// One atomic batch (e.g. a transactional mutation) that touched several
			// subscriptions — bundled into one message so the client applies them in
			// a single frame, never showing a torn cross-collection intermediate.
			type: 'frame';
			version?: number;
			cursor?: string;
			diffs: FrameDiff<T>[];
	  }
	| {
			// A presence room changed: members joined, updated state, or left.
			type: 'presence';
			room: string;
			joined: PresenceMember<T>[];
			updated: PresenceMember<T>[];
			left: string[];
	  }
	| { type: 'error'; id?: string; message: string }
	| {
			type: 'ack';
			mutationId: number;
			operationId?: string;
			result?: unknown;
	  }
	| {
			type: 'reject';
			mutationId: number;
			operationId?: string;
			message: string;
			/** Typed in 2.22; absent frames are treated as permanent. */
			rejection?: SyncMutationRejection;
	  }
);
