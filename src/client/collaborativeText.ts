import { managedEditor } from './managedEditor';
import type { SyncSession } from './session';
import { createSyncCollection } from './syncCollection';
import type { SyncCollectionStatus } from './syncCollection';
import { createTextCrdt } from '../crdt';
import type { CrdtText, TextState } from '../crdt';
import type { RowKey } from '../engine/types';

/**
 * Options for a live collaborative-text binding. It subscribes to a sync
 * collection, tracks one row's CRDT field, and merges remote edits into a local
 * replica — so the visible text reflects everyone's edits and converges. Edits
 * are sent through the engine's auto-registered `"<collection>:merge"` mutation
 * (override with `mutation`), which merges instead of overwriting.
 */
export type CollaborativeTextOptions<State = TextState> = {
	synthetic?: true;
	/** A dedicated protected document session. Closing retires its namespace. */
	session?: SyncSession;
	onStorageError?: (error: Error) => void;
	socketTicket?: () => Promise<string>;
	/** The sync WebSocket URL (same one your collections use). */
	url: string;
	/** Collection (and table) name holding the document rows. */
	collection: string;
	/** Query params forwarded to the collection hydrate/authorize functions. */
	params?: unknown;
	/** Which row to edit (its key value). */
	id: RowKey;
	/** The row field holding the CRDT state. */
	field: string;
	/** The row's key field name (defaults to `"id"`). */
	keyField?: string;
	/** Mutation to send edits through (defaults to `"<collection>:merge"`). */
	mutation?: string;
	/** This client's replica id (defaults to a random UUID). */
	replica?: string;
	/**
	 * CRDT backend factory (defaults to the first-party RGA `createTextCrdt`).
	 * Pass e.g. `(replica) => createYjsText(replica)` from `@absolutejs/sync-yjs`
	 * — it must match the backend the server registered for this field.
	 */
	create?: (replica: string, initial?: State) => CrdtText<State>;
	/** WebSocket implementation (defaults to the global one). */
	webSocketImpl?: typeof WebSocket;
};

export type CollaborativeTextState = {
	/** The current merged, visible text. */
	text: string;
	/** The underlying collection's connection status. */
	status: SyncCollectionStatus;
	/**
	 * Whether the authoritative document row has hydrated at least once. Clients
	 * can keep an editor read-only until this becomes true. An edit submitted
	 * before hydration is a change from the empty text this replica knew: it
	 * is applied to the local replica, merged with the snapshot when it
	 * arrives (so typed text is inserted, never replacing the document) and
	 * sent then. Setting the empty text before hydration changes nothing.
	 */
	ready: boolean;
	/**
	 * Edits made here that the server hasn't confirmed yet: sent and awaiting
	 * an acknowledgement, or held until the document hydrates. An editor can
	 * show "saving" while this is above zero and "saved" once it is zero.
	 */
	unsent: number;
	/**
	 * Why the server refused the last edit it refused, until a later edit is
	 * confirmed. Refused edits are not retried, so the text on screen may
	 * hold changes the server doesn't have.
	 */
	refused: string | null;
};

export type CollaborativeText = {
	get: () => CollaborativeTextState;
	subscribe: (run: (state: CollaborativeTextState) => void) => () => void;
	/** Reconcile the local text to `next` and broadcast the merged state. */
	setText: (next: string) => void;
	/** Stable anchor for a caret at visible `index` — broadcast it (e.g. via
	 * presence) for collaborative cursors that survive concurrent edits. */
	anchorAt: (index: number) => string | null;
	/** Current visible index of a caret anchored after `anchor`. */
	indexOfAnchor: (anchor: string | null) => number;
	close: () => void;
};

/**
 * Framework-agnostic controller behind the `useCollaborativeText` bindings. Opens
 * a {@link createSyncCollection}, so create it on the client only (the framework
 * wrappers do this in an effect / on mount).
 */
export const createCollaborativeText = <State = TextState>(
	options: CollaborativeTextOptions<State>
): CollaborativeText => {
	if (options.synthetic !== true) return managedEditor(options);
	if (options.session) throw Error('Synthetic editor cannot use a session');
	const keyField = options.keyField ?? 'id';
	const mutation = options.mutation ?? `${options.collection}:merge`;
	const replica = options.replica ?? globalThis.crypto.randomUUID();
	const make =
		options.create ??
		((id: string) => createTextCrdt(id) as unknown as CrdtText<State>);
	const crdt = make(replica);

	let current: CollaborativeTextState = {
		ready: false,
		refused: null,
		status: 'connecting',
		text: '',
		unsent: 0
	};
	let closed = false;
	/* Edits made before the first snapshot, already applied to the local
	 * replica as changes from the empty text it knew. They are sent once the
	 * snapshot has merged in. Replaying the held text against the hydrated
	 * document instead (the old behavior) deleted every character the
	 * replica had never seen: an editor that set "" while loading emptied
	 * Embroidery Place's Storefront.tsx on open (2026-12-02). */
	let heldBeforeHydration = false;
	const subscribers = new Set<(state: CollaborativeTextState) => void>();
	const emit = () => {
		for (const run of subscribers) {
			run(current);
		}
	};

	const collection = createSyncCollection<Record<string, unknown>>({
		collection: options.collection,
		key: (row) => row[keyField] as RowKey,
		params: options.params,
		url: options.url,
		webSocketImpl: options.webSocketImpl
	});

	const settle = (refused?: string) => {
		if (closed) return;
		current = {
			...current,
			refused: refused === undefined ? null : refused,
			unsent: Math.max(0, current.unsent - 1)
		};
		emit();
	};

	const send = () => {
		// Upload only this edit's ops when the backend supports delta-state
		// (O(edit)); otherwise the full state. The server merges either the
		// same way (union) and keeps full state for late-joiner hydration.
		const payload = crdt.takeDelta ? crdt.takeDelta() : crdt.state();
		collection
			.mutate({
				args: { [keyField]: options.id, [options.field]: payload },
				name: mutation
			})
			.then(
				() => settle(),
				(error: unknown) =>
					settle(
						error instanceof Error ? error.message : String(error)
					)
			);
	};

	const broadcast = (next: string) => {
		crdt.setText(next);
		current = { ...current, text: next, unsent: current.unsent + 1 };
		emit();
		send();
	};

	const apply = (state: {
		data: Record<string, unknown>[];
		status: SyncCollectionStatus;
	}) => {
		let { text } = current;
		const row = state.data.find(
			(candidate) => candidate[keyField] === options.id
		);
		const fieldState = row?.[options.field];
		if (fieldState !== undefined) {
			// Idempotent for our own echoes; folds in other replicas' edits.
			crdt.merge(fieldState as State);
			text = crdt.text();
		}
		const ready = current.ready || fieldState !== undefined;
		current = { ...current, ready, status: state.status, text };
		emit();
		if (ready && heldBeforeHydration) {
			heldBeforeHydration = false;
			// The held edits are in the replica already, merged with the
			// snapshot above; they were counted once while held.
			send();
		}
	};
	apply(collection.get());
	const unsubscribe = collection.subscribe(apply);

	return {
		get: () => current,
		subscribe(run) {
			subscribers.add(run);
			run(current);

			return () => {
				subscribers.delete(run);
			};
		},
		setText(next) {
			if (closed) throw Error('Document closed');
			if (!current.ready) {
				// Nothing to change: the empty text an editor reports while
				// it loads must not become an edit.
				if (next === crdt.text()) return;
				crdt.setText(next);
				// However often it changes before hydration, it is sent once.
				const held = heldBeforeHydration;
				heldBeforeHydration = true;
				current = {
					...current,
					text: next,
					unsent: held ? current.unsent : current.unsent + 1
				};
				emit();
				return;
			}
			broadcast(next);
		},
		anchorAt: (index) => crdt.anchorAt?.(index) ?? null,
		indexOfAnchor: (anchor) => crdt.indexOfAnchor?.(anchor) ?? 0,
		close() {
			closed = true;
			current = {
				ready: false,
				status: 'closed',
				text: '',
				unsent: 0,
				refused: null
			};
			emit();
			unsubscribe();
			collection.close();
			subscribers.clear();
		}
	};
};
