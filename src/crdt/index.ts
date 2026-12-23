/**
 * Conflict-free replicated data types (CRDTs) for multiplayer/offline editing —
 * pure, dependency-free, and isomorphic (use the same code client and server).
 *
 * These are *state-based* CRDTs (CvRDTs): every `merge` is commutative,
 * associative, and idempotent, so replicas that exchange state in any order
 * converge to the same value. That fits the sync engine without engine changes:
 * store the CRDT state as a row field, have a mutation `merge` the incoming
 * state into the stored one (concurrent writes combine instead of clobbering),
 * and have each client merge the broadcast state into its local edits.
 */

export { orSet } from './orSet';
export type { OrSetState } from './orSet';
export { lwwMap } from './lwwMap';
export type { LwwMapEntry, LwwMapState } from './lwwMap';
export { createList, listOf, mergeListState } from './list';
export type { ListCrdt, ListElement, ListState } from './list';

const sumValues = (counts: Record<string, number>) =>
	Object.values(counts).reduce((total, value) => total + value, 0);

const mergeMax = (
	a: Record<string, number>,
	b: Record<string, number>
): Record<string, number> => {
	const merged: Record<string, number> = { ...a };
	for (const [replica, value] of Object.entries(b)) {
		merged[replica] = Math.max(merged[replica] ?? 0, value);
	}
	return merged;
};

/* ─── PN-counter ─── */

/** A counter that survives concurrent increments/decrements across replicas. */
export type CounterState = {
	increments: Record<string, number>;
	decrements: Record<string, number>;
};

export const counter = {
	create: (): CounterState => ({ increments: {}, decrements: {} }),
	/** Current value: total increments minus total decrements. */
	value: (state: CounterState) =>
		sumValues(state.increments) - sumValues(state.decrements),
	increment: (
		state: CounterState,
		replica: string,
		by = 1
	): CounterState => ({
		increments: {
			...state.increments,
			[replica]: (state.increments[replica] ?? 0) + by
		},
		decrements: state.decrements
	}),
	decrement: (
		state: CounterState,
		replica: string,
		by = 1
	): CounterState => ({
		increments: state.increments,
		decrements: {
			...state.decrements,
			[replica]: (state.decrements[replica] ?? 0) + by
		}
	}),
	/** Merge by taking the max count seen per replica (monotonic). */
	merge: (a: CounterState, b: CounterState): CounterState => ({
		increments: mergeMax(a.increments, b.increments),
		decrements: mergeMax(a.decrements, b.decrements)
	})
};

/* ─── LWW register ─── */

/** A single value where the latest write wins (ties broken by replica id). */
export type LwwState<T> = { value: T; timestamp: number; replica: string };

export const lww = {
	create: <T>(
		value: T,
		replica: string,
		timestamp = Date.now()
	): LwwState<T> => ({ value, timestamp, replica }),
	set: <T>(
		value: T,
		replica: string,
		timestamp = Date.now()
	): LwwState<T> => ({
		value,
		timestamp,
		replica
	}),
	/** Keep the entry with the higher timestamp (replica id breaks ties). */
	merge: <T>(a: LwwState<T>, b: LwwState<T>): LwwState<T> => {
		if (b.timestamp > a.timestamp) {
			return b;
		}
		if (b.timestamp < a.timestamp) {
			return a;
		}
		return b.replica > a.replica ? b : a;
	}
};

/* ─── Collaborative text ─── */

/**
 * The contract a collaborative-text CRDT exposes, independent of the algorithm
 * behind it. Implemented first-party by the RGA below ({@link createTextCrdt})
 * and by third-party backends in the `sync-adapters` repo (e.g.
 * `@absolutejs/sync-yjs`). `State` is whatever that backend persists and
 * broadcasts — JSON ({@link TextState}) for the RGA, a base64 update for Yjs.
 */
export type CrdtText<State> = {
	/** The current visible text. */
	text: () => string;
	/** Reconcile the local text to `next` (the backend computes the edit). */
	setText: (next: string) => void;
	/** Merge another replica's state in (e.g. a broadcast from the server). */
	merge: (state: State) => void;
	/** The full serializable state to persist/broadcast (for hydration). */
	state: () => State;
	/**
	 * The locally-authored changes since the last call (a delta-state), then clears
	 * the buffer. A delta merges exactly like a full state (union), so a client can
	 * upload just its new ops — O(edit) instead of O(doc) — while the server keeps
	 * full state. Optional: backends without delta support fall back to `state()`.
	 */
	takeDelta?: () => State;
	/**
	 * The stable anchor for a caret at visible `index` — the id of the element the
	 * caret sits after (`null` = document start). Broadcast this instead of a raw
	 * index so a caret survives concurrent edits. Optional (text backends provide it).
	 */
	anchorAt?: (index: number) => string | null;
	/** The current visible index of a caret anchored after `anchor` (see {@link anchorAt}). */
	indexOfAnchor?: (anchor: string | null) => number;
};

/**
 * The minimal server-side surface the engine needs to auto-merge a CRDT field on
 * write (see `engine.registerCrdt`): combine two states and produce an empty one.
 * Both the first-party {@link rgaText} and `@absolutejs/sync-yjs`'s `yjsText`
 * satisfy it, as does any {@link TextCrdtAdapter}.
 */
export type CrdtMergeable<State> = {
	empty: () => State;
	merge: (a: State, b: State) => State;
};

/**
 * A pluggable collaborative-text backend. `create` mints a live doc for a
 * replica; `merge` combines two persisted states server-side (no live instance
 * needed — for the merge-on-write mutation); `empty`/`textOf` are conveniences.
 * Swap the first-party {@link rgaText} for an adapter to get a different engine
 * (e.g. Yjs) behind the exact same call sites.
 */
export type TextCrdtAdapter<State> = CrdtMergeable<State> & {
	create: (replica: string, initial?: State) => CrdtText<State>;
	textOf: (state: State) => string;
	/** Optionally bound state growth (e.g. drop unreferenced tombstones). */
	compact?: (state: State) => State;
};

/* ─── Collaborative text (RGA) — the first-party backend ─── */

/** One inserted character in the replicated sequence (kept as a tombstone if deleted). */
export type TextElement = {
	id: string;
	replica: string;
	clock: number;
	/** Id of the element this was inserted after (`null` = start of document). */
	after: string | null;
	value: string;
	deleted: boolean;
};

/** Serializable state of a {@link TextCrdt} — safe to store as a row field. */
export type TextState = { elements: TextElement[]; retired?: string[] };

// Sibling order (same `after`): higher clock first, then higher replica id.
const compare = (a: TextElement, b: TextElement) => {
	if (a.clock !== b.clock) {
		return b.clock - a.clock;
	}
	if (a.replica === b.replica) {
		return 0;
	}
	return a.replica > b.replica ? -1 : 1;
};

/** Flatten the sequence into document order (an iterative RGA pre-order walk). */
const linearize = (elements: TextElement[]): TextElement[] => {
	const present = new Set(elements.map((element) => element.id));
	const children = new Map<string | null, TextElement[]>();
	for (const element of elements) {
		// An element whose anchor was compacted/GC'd away (or never seen) is an
		// orphan — re-root it deterministically instead of dropping its content.
		const anchor =
			element.after !== null && !present.has(element.after)
				? null
				: element.after;
		const list = children.get(anchor);
		if (list === undefined) {
			children.set(anchor, [element]);
		} else {
			list.push(element);
		}
	}
	for (const list of children.values()) {
		list.sort(compare);
	}
	const ordered: TextElement[] = [];
	const stack = [...(children.get(null) ?? [])].reverse();
	while (stack.length > 0) {
		const element = stack.pop()!;
		ordered.push(element);
		const kids = children.get(element.id);
		if (kids !== undefined) {
			for (let index = kids.length - 1; index >= 0; index -= 1) {
				stack.push(kids[index]!);
			}
		}
	}
	return ordered;
};

/** The visible string of a text-CRDT state. Pure — use it server-side too. */
export const textOf = (state: TextState): string =>
	linearize(state.elements)
		.filter((element) => !element.deleted)
		.map((element) => element.value)
		.join('');

/** Merge two text-CRDT states (commutative/idempotent). Pure — for server mutations. */
export const mergeTextState = (a: TextState, b: TextState): TextState => {
	const retired = new Set([...(a.retired ?? []), ...(b.retired ?? [])]);
	const byId = new Map<string, TextElement>();
	for (const id of retired) {
		if (
			typeof id !== 'string' ||
			!/^.+:[1-9][0-9]*$/.test(id) ||
			!Number.isSafeInteger(Number(id.slice(id.lastIndexOf(':') + 1)))
		)
			throw Error('Invalid retired id');
	}
	for (const element of [...a.elements, ...b.elements]) {
		const { id, after, replica, clock, value, deleted } = element;
		if (
			!Number.isSafeInteger(clock) ||
			clock <= 0 ||
			typeof replica !== 'string' ||
			!replica ||
			id !== replica + ':' + clock ||
			typeof value !== 'string' ||
			[...value].length !== 1 ||
			typeof deleted !== 'boolean' ||
			(after !== null && typeof after !== 'string')
		)
			throw Error('Invalid text operation');
		if (retired.has(id)) continue;
		const prior = byId.get(id);
		if (prior && (prior.after !== after || prior.value !== value))
			throw Error('Conflicting text operation');
		byId.set(id, {
			id,
			after,
			replica,
			clock,
			value,
			deleted: deleted || prior?.deleted === true
		});
	}
	for (const element of byId.values()) {
		const anchor =
			element.after === null ? undefined : byId.get(element.after);
		if (anchor && anchor.clock >= element.clock)
			throw Error('Invalid text anchor');
	}
	return {
		elements: [...byId.values()],
		...(retired.size ? { retired: [...retired].sort() } : {})
	};
};
/** How many tombstones (deleted-but-retained elements) a state carries. Use it
 * to decide when to {@link compact} (e.g. a server-side threshold). */
export const tombstoneCount = (state: TextState): number =>
	state.elements.reduce(
		(total, element) => (element.deleted ? total + 1 : total),
		0
	);

/**
 * Drop tombstones that no remaining element anchors to (`after`), bounding state
 * growth from deletions — the visible text is unchanged. Pure.
 *
 * Retain removed IDs so an older full state cannot restore deleted content.
 * Live server compaction instead requires a reviewed generation change.
 */
export const compact = (state: TextState): TextState => {
	const byId = new Map(
		state.elements.map((element) => [element.id, element])
	);
	// Keep a tombstone only if it lies on the `after`-chain from a live element
	// (so positions are preserved); a deleted run that nothing live anchors
	// through is dropped. Walk each live element's chain of tombstone anchors.
	const keep = new Set<string>();
	for (const element of state.elements) {
		if (element.deleted) {
			continue;
		}
		let anchor = element.after;
		while (anchor !== null && !keep.has(anchor)) {
			const target = byId.get(anchor);
			if (target === undefined || !target.deleted) {
				break;
			}
			keep.add(anchor);
			anchor = target.after;
		}
	}
	return {
		retired: [
			...new Set([
				...(state.retired ?? []),
				...state.elements
					.filter((e) => e.deleted && !keep.has(e.id))
					.map((e) => e.id)
			])
		].sort(),
		elements: state.elements.filter(
			(element) => !element.deleted || keep.has(element.id)
		)
	};
};

/** The RGA text CRDT — {@link CrdtText} plus direct positional edits. */
export type TextCrdt = CrdtText<TextState> & {
	/** Insert `value` at visible `index`. */
	insert: (index: number, value: string) => void;
	/** Tombstone `count` visible characters from `index`. */
	delete: (index: number, count: number) => void;
	/** Locally-authored changes since the last call, then clears the buffer. */
	takeDelta: () => TextState;
	/** The stable element-id anchor for a caret at visible `index`. */
	anchorAt: (index: number) => string | null;
	/** The current visible index of a caret anchored after `anchor`. */
	indexOfAnchor: (anchor: string | null) => number;
};

/**
 * A collaborative text buffer backed by an RGA sequence CRDT. Concurrent inserts
 * and deletes from different replicas merge without conflict and converge. Drive
 * it from an input via {@link TextCrdt.setText}; persist/broadcast
 * {@link TextCrdt.state}; apply remote state via {@link TextCrdt.merge}.
 */
export const createTextCrdt = (
	replica: string,
	initial?: TextState
): TextCrdt => {
	const elements = new Map<string, TextElement>();
	// Elements this replica created or tombstoned since the last takeDelta — the
	// delta to broadcast. Local edits add here; `merge` (remote) deliberately
	// does not, so a client only ever re-broadcasts its own ops.
	const pending = new Map<string, TextElement>();
	let clock = 0;
	let retired: string[] = [];
	const merge = (state: TextState) => {
		const merged = mergeTextState(
			{ elements: [...elements.values()], retired },
			state
		);
		retired = merged.retired ?? [];
		elements.clear();
		for (const id of retired) {
			pending.delete(id);
			clock = Math.max(clock, Number(id.slice(id.lastIndexOf(':') + 1)));
		}
		for (const element of merged.elements) {
			elements.set(element.id, element);
			clock = Math.max(clock, element.clock);
		}
	};
	if (initial) merge(initial);
	const visible = () =>
		linearize([...elements.values()]).filter((element) => !element.deleted);

	const insert = (index: number, value: string) => {
		const seen = visible();
		let after = index <= 0 ? null : (seen[index - 1]?.id ?? null);
		for (const char of [...value]) {
			clock += 1;
			const element: TextElement = {
				id: `${replica}:${clock}`,
				replica,
				clock,
				after,
				value: char,
				deleted: false
			};
			elements.set(element.id, element);
			pending.set(element.id, element);
			after = element.id;
		}
	};

	const remove = (index: number, count: number) => {
		const seen = visible();
		for (let offset = 0; offset < count; offset += 1) {
			const target = seen[index + offset];
			if (target !== undefined) {
				const tombstoned = { ...target, deleted: true };
				elements.set(target.id, tombstoned);
				pending.set(target.id, tombstoned);
			}
		}
	};

	return {
		text: () => textOf({ elements: [...elements.values()] }),
		insert,
		delete: remove,
		merge,
		// Reconcile to `next` by editing only the changed middle: keep the common
		// prefix/suffix, delete the old middle, insert the new — so two clients
		// typing in different places merge instead of overwriting.
		setText: (value) => {
			const next = [...value];
			const current = visible().map((e) => e.value);
			if (current.join('') === value) {
				return;
			}
			let prefix = 0;
			const maxPrefix = Math.min(current.length, next.length);
			while (prefix < maxPrefix && current[prefix] === next[prefix]) {
				prefix += 1;
			}
			let suffix = 0;
			while (
				suffix < maxPrefix - prefix &&
				current[current.length - 1 - suffix] ===
					next[next.length - 1 - suffix]
			) {
				suffix += 1;
			}
			const removed = current.length - prefix - suffix;
			if (removed > 0) {
				remove(prefix, removed);
			}
			const inserted = next.slice(prefix, next.length - suffix).join('');
			if (inserted.length > 0) {
				insert(prefix, inserted);
			}
		},
		state: () => ({
			elements: [...elements.values()].map((e) => ({ ...e })),
			...(retired.length ? { retired: [...retired] } : {})
		}),
		takeDelta: () => {
			const delta = {
				elements: [...pending.values()].map((e) => ({ ...e }))
			};
			pending.clear();

			return delta;
		},
		anchorAt: (index) => {
			if (index <= 0) {
				return null;
			}
			const seen = visible();

			return seen[Math.min(index, seen.length) - 1]?.id ?? null;
		},
		indexOfAnchor: (anchor) => {
			if (anchor === null) {
				return 0;
			}
			// Count visible elements up to (and including) the anchor — the caret
			// renders right after it. A deleted/compacted anchor resolves to the
			// next visible position, so a caret never lands on stale text.
			let visibleCount = 0;
			for (const element of linearize([...elements.values()])) {
				if (!element.deleted) {
					visibleCount += 1;
				}
				if (element.id === anchor) {
					return visibleCount;
				}
			}

			return visibleCount;
		}
	};
};

/**
 * The first-party collaborative-text backend (the RGA above) packaged as a
 * {@link TextCrdtAdapter}. Zero dependencies. Use it directly, or swap in an
 * adapter from `sync-adapters` (e.g. `@absolutejs/sync-yjs`) for the same shape.
 */
export const rgaText: TextCrdtAdapter<TextState> = {
	compact,
	create: createTextCrdt,
	empty: () => ({ elements: [] }),
	merge: mergeTextState,
	textOf
};
