import {
	draftKey,
	SyncPolicyUnavailable,
	claimSyncOperation,
	holdSyncOperation,
	requireSession,
	type SyncSession
} from './session';
import type { ServerFrame } from '../engine/frames';
import type { RowKey } from '../engine/types';
import type {
	MutateOptions,
	OptimisticDraft,
	SerializableOptimisticOperation,
	SyncCollectionState,
	SyncCollectionStatus
} from './syncCollection';
import { createSyncOperationId, ensureSyncInstallationId } from './localStore';
import type {
	LocalCollectionRecord,
	LocalMutationRecord,
	LocalOptimisticOperation,
	SyncLocalConflictPolicy,
	SyncLocalStore
} from './localStore';
import { jsonSerializer, type FrameSerializer } from '../serializer';
import {
	createReconnectBackoff,
	hasReconnectHealthyFrameType
} from './reconnectBackoff';
import {
	getSyncClientRuntimeTransport,
	registerSyncRuntimeClient
} from './runtimeTransport';
import type {
	SyncClientConnectionStatus,
	SyncClientStatus,
	SyncFlushOptions,
	SyncFlushResult
} from './runtimeTransport';
import {
	SyncMutationRejectedError,
	type SyncMutationRejection
} from '../reconciliation';

const serverFrameTypes = [
	'snapshot',
	'diff',
	'frame',
	'error',
	'ack',
	'reject'
] as const;

export type SyncClientOptions = {
	/** WebSocket URL of the {@link syncSocket} endpoint (e.g. `ws://host/sync/ws`). */
	url: string;
	/** WebSocket implementation; defaults to the global one (pass for tests/SSR). */
	webSocketImpl?: typeof WebSocket;
	/** Fetch a new short-lived, single-use ticket before every connection or
	 * reconnect. The ticket is sent in the first WebSocket frame, never a URL. */
	socketTicket?: () => Promise<string>;
	/** Initial reconnect backoff (ms); doubles per attempt. Defaults to 500. */
	reconnectMs?: number;
	/** Max reconnect backoff (ms). Defaults to 10000. */
	maxReconnectMs?: number;
	/** Called with the message of any server `error` frame. */
	onError?: (message: unknown) => void;
	/**
	 * Wire-format serializer (1.16.0). Defaults to `jsonSerializer` — the
	 * historical JSON-over-WS behavior. MUST match the server's `syncSocket`
	 * serializer; opt into a binary one (msgpack, cbor, custom) on both
	 * ends to cut bandwidth + parse CPU on large snapshots.
	 */
	serializer?: FrameSerializer;
	/**
	 * Opt into restart-safe local-first state. The AbsoluteJS integration layer
	 * can provision this from Auth and the active runtime; direct users provide
	 * one principal namespace.
	 */
	durable?: DurableSyncClientOptions;
};

export type DurableSyncClientOptions = {
	session?: SyncSession;
	synthetic?: true;
	store: SyncLocalStore;
	/** Stable authenticated principal/tenant partition. Never reuse across users. */
	namespace: string;
	/** Injectable UUID source for deterministic tests. */
	createId?: () => string;
	/** Storage failures are reported here and through the client's `onError`. */
	onError?: (error: unknown) => void;
	/** Inclusive automatic delivery ceiling. Defaults to 5 attempts. */
	maxAttempts?: number;
	/** Client-side retry delay when the server provides no hint. */
	retryBackoff?: (attempt: number) => number;
};

export type SyncCollectionHandleOptions<T> = {
	/** Registered collection name to subscribe to. */
	collection: string;
	/** Query params forwarded to the server collection. */
	params?: unknown;
	/** Row identity. Defaults to `row.id`. */
	key?: (row: T) => RowKey;
	/**
	 * Stable persistence key. Defaults to collection + canonicalized params.
	 * Set explicitly when params are not JSON-serializable.
	 */
	localKey?: string;
};

export type SyncCollectionHandle<T> = {
	/** Current state snapshot (stable until the next change). */
	get: () => SyncCollectionState<T>;
	/** Subscribe to state changes; returns an unsubscribe. */
	subscribe: (
		listener: (state: SyncCollectionState<T>) => void
	) => () => void;
	/** Run a server mutation, optionally applying it optimistically. */
	mutate: <R = unknown>(options: MutateOptions<T>) => Promise<R>;
	/** Unsubscribe this collection (the socket stays open for others). */
	close: () => void;
};

export type SyncClient = {
	/** Subscribe to a collection over the shared socket. */
	collection: <T>(
		options: SyncCollectionHandleOptions<T>
	) => SyncCollectionHandle<T>;
	/**
	 * Force-close the underlying WebSocket without tearing down state. The
	 * auto-reconnect loop fires after `reconnectMs`; each entry's
	 * `appliedVersion` is preserved so the resumed connection's subscribe
	 * carries `since` and the engine replies with a catch-up diff (or a
	 * fresh snapshot if the change log no longer covers the gap).
	 *
	 * Useful for simulating an offline blip in tests and for benches that
	 * measure catch-up cost specifically (vs cold-hydration on a fresh
	 * client). No-op if the socket is already closed.
	 */
	disconnect: () => void;
	/** Reconnect immediately, refreshing any runtime-provided socket ticket. */
	reconnect: () => void;
	/** Current connection/outbox state without framework coupling. */
	status: () => SyncClientStatus;
	/** Subscribe to status changes; immediately emits the current state. */
	subscribeStatus: (
		listener: (status: SyncClientStatus) => void
	) => () => void;
	/** Retained operations requiring explicit remediation. */
	listDeadLetters: () => Promise<LocalMutationRecord[]>;
	/** Move a dead letter back to the pending outbox and retry it. */
	retryDeadLetter: (operationId: string) => Promise<void>;
	/** Replace a dead letter with a new argument-changing intent and operation ID. */
	rebaseDeadLetter: (operationId: string, args: unknown) => Promise<string>;
	/** Permanently discard one dead letter. */
	discardDeadLetter: (operationId: string) => Promise<void>;
	/** Reconnect and wait within a finite budget for the current outbox to settle. */
	flush: (options?: SyncFlushOptions) => Promise<SyncFlushResult>;
	/** Close the socket and every handle. */
	close: () => void;
};

type PendingMutation = {
	sent?: boolean;
	claimed?: LocalMutationRecord;
	mutationId: number;
	operationId?: string;
	ownerKey: string;
	name: string;
	args: unknown;
	optimistic?: (draft: OptimisticDraft<unknown>) => void;
	optimisticOperations: LocalOptimisticOperation[];
	inverse: LocalOptimisticOperation[];
	resolve?: (result: unknown) => void;
	reject?: (error: unknown) => void;
	attempts: number;
	createdAt: number;
	nextAttemptAt?: number;
	sending?: boolean;
	conflictPolicy?: SyncLocalConflictPolicy;
	conflictAttempts?: number;
	supersedesOperationId?: string;
};

type Entry = {
	id: string;
	localKey: string;
	collection: string;
	params: unknown;
	key: (row: unknown) => RowKey;
	headlessKey: 'id' | undefined;
	confirmed: Map<RowKey, unknown>;
	state: SyncCollectionState<unknown>;
	listeners: Set<(state: SyncCollectionState<unknown>) => void>;
	appliedVersion: number;
	/**
	 * Most-recent cross-instance resume cursor for this entry (1.18.0+).
	 * Captured from every snapshot/diff/frame that carries a `cursor` field
	 * and round-tripped on reconnect as `since`. Falls back to
	 * `appliedVersion` when the server doesn't surface a cursor (pre-1.17
	 * server, or a single-instance setup before a cluster bus connects).
	 */
	cursor: string | undefined;
	closed: boolean;
	hydrated: Promise<void>;
};

const canonicalJson = (value: unknown): string => {
	const seen = new Set<object>();
	const normalize = (input: unknown): unknown => {
		if (input === undefined) return null;
		if (
			input === null ||
			typeof input === 'string' ||
			typeof input === 'boolean'
		) {
			return input;
		}
		if (typeof input === 'number') {
			if (!Number.isFinite(input)) {
				throw new Error(
					'Sync collection params must contain finite numbers; provide an explicit localKey'
				);
			}
			return input;
		}
		if (typeof input !== 'object') {
			throw new Error(
				'Sync collection params must be JSON-serializable; provide an explicit localKey'
			);
		}
		if (seen.has(input)) {
			throw new Error(
				'Sync collection params contain a cycle; provide an explicit localKey'
			);
		}
		seen.add(input);
		try {
			if (Array.isArray(input)) return input.map(normalize);
			const prototype = Object.getPrototypeOf(input);
			if (prototype !== Object.prototype && prototype !== null) {
				throw new Error(
					'Sync collection params must use plain objects; provide an explicit localKey'
				);
			}
			return Object.fromEntries(
				Object.entries(input as Record<string, unknown>)
					.sort(([a], [b]) => a.localeCompare(b))
					.map(([key, item]) => [key, normalize(item)])
			);
		} finally {
			seen.delete(input);
		}
	};
	return JSON.stringify(normalize(value));
};

const defaultLocalKey = (collection: string, params: unknown): string =>
	params === undefined
		? collection
		: `${collection}:${canonicalJson(params)}`;

const ticketAuthenticatedSocketUrl = (url: string) => {
	if (/(?:\?|&)__absolute_auth=/u.test(url)) return url;
	const hashAt = url.indexOf('#');
	const beforeHash = hashAt === -1 ? url : url.slice(0, hashAt);
	const hash = hashAt === -1 ? '' : url.slice(hashAt);
	const separator = beforeHash.includes('?') ? '&' : '?';

	return `${beforeHash}${separator}__absolute_auth=ticket${hash}`;
};

/**
 * A multiplexed sync client: one WebSocket serving many live collections. Its
 * reason to exist over per-collection {@link createSyncCollection} is the
 * **consistent frame** — when one atomic mutation touches several collections,
 * the server bundles the diffs into a single `frame` and this client applies
 * them all (to every collection's confirmed state) before notifying any
 * listener, so a view reading multiple collections never paints a torn
 * intermediate where one moved and the other hasn't.
 *
 * Reads: subscribe, apply snapshot then diffs/frames, resume on reconnect.
 * Writes: per-collection optimistic overlay, reconciled on ack/reject and
 * replayed on reconnect (make server mutations idempotent).
 */
export const createSyncClient = (options: SyncClientOptions): SyncClient => {
	const runtime = getSyncClientRuntimeTransport();
	const socketTicket = options.socketTicket ?? runtime?.socketTicket;
	const config = options.durable ?? runtime?.durable;
	const durable = config ? { ...config } : undefined;
	const session = durable ? requireSession(durable) : undefined;
	const wire = (frame: Parameters<FrameSerializer['encodeClient']>[0]) =>
		serializer.encodeClient(
			session
				? ({ type: 'managed', sessionKey: session.key, frame } as never)
				: frame
		);
	const reconnectMs = options.reconnectMs ?? 500;
	const maxReconnectMs = options.maxReconnectMs ?? 10_000;
	const maxAttempts = durable?.maxAttempts ?? 5;
	if (!Number.isInteger(maxAttempts) || maxAttempts < 1) {
		throw new TypeError('durable.maxAttempts must be a positive integer');
	}
	const retryBackoff =
		durable?.retryBackoff ??
		((attempt: number) => Math.min(30_000, 500 * 2 ** (attempt - 1)));
	const serializer: FrameSerializer = options.serializer ?? jsonSerializer;
	const Impl =
		options.webSocketImpl ?? runtime?.webSocketImpl ?? globalThis.WebSocket;
	if (!Impl) {
		throw new Error(
			'createSyncClient requires WebSocket. Run in a browser or pass webSocketImpl.'
		);
	}

	const entries = new Map<string, Entry>();
	const pending: PendingMutation[] = [];
	const mutationOwner = new Map<number, PendingMutation>();
	const deadLetters = new Map<string, LocalMutationRecord>();
	const retryTimers = new Map<string, ReturnType<typeof setTimeout>>();
	const statusListeners = new Set<(status: SyncClientStatus) => void>();
	let nextEntryId = 0;
	let mutationSeq = 0;
	let installationId: string | undefined;

	let socket: WebSocket | undefined;
	let connected = false;
	let closed = false;
	const reconnectBackoff = createReconnectBackoff(
		reconnectMs,
		maxReconnectMs
	);
	let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
	let immediateReconnect = false;
	let clientStatus: SyncClientStatus = {
		automaticResolutions: 0,
		connection: 'connecting',
		conflicts: 0,
		deadLetters: 0,
		pending: 0
	};

	const snapshotStatus = (): SyncClientStatus => ({ ...clientStatus });
	const updateStatus = (patch: Partial<SyncClientStatus> = {}) => {
		const oldestPendingAt = pending.reduce<number | undefined>(
			(oldest, mutation) =>
				oldest === undefined
					? mutation.createdAt
					: Math.min(oldest, mutation.createdAt),
			undefined
		);
		const retained = [...deadLetters.values()];
		const oldestDeadLetterAt = retained.reduce<number | undefined>(
			(oldest, record) => {
				const at = record.deadLetteredAt ?? record.createdAt;
				return oldest === undefined ? at : Math.min(oldest, at);
			},
			undefined
		);
		clientStatus = {
			...clientStatus,
			...patch,
			pending: pending.length,
			deadLetters: deadLetters.size,
			conflicts: retained.filter(
				(record) => record.rejection?.kind === 'conflict'
			).length,
			...(oldestDeadLetterAt === undefined ? {} : { oldestDeadLetterAt }),
			...(oldestPendingAt === undefined ? {} : { oldestPendingAt })
		};
		if (oldestPendingAt === undefined) delete clientStatus.oldestPendingAt;
		if (oldestDeadLetterAt === undefined)
			delete clientStatus.oldestDeadLetterAt;
		for (const listener of statusListeners) listener(snapshotStatus());
	};

	const notify = (entry: Entry) => {
		for (const listener of entry.listeners) {
			listener(entry.state);
		}
	};

	/** Recompute one entry's visible state (confirmed + optimistic), no notify. */
	const rebuild = (
		entry: Entry,
		patch: Partial<SyncCollectionState<unknown>> = {}
	) => {
		const working = new Map(entry.confirmed);
		const draft: OptimisticDraft<unknown> = {
			set: (row) => working.set(entry.key(row), row),
			delete: (rowKey) => working.delete(rowKey)
		};
		for (const mutation of pending) {
			if (mutation.ownerKey === entry.localKey) {
				mutation.optimistic?.(draft);
			}
			for (const operation of mutation.optimisticOperations) {
				if (operation.collection !== entry.localKey) continue;
				if (operation.type === 'delete') draft.delete(operation.key);
				else draft.set(operation.row);
			}
		}
		entry.state = {
			...entry.state,
			...patch,
			data: [...working.values()]
		};
	};

	const recompute = (
		entry: Entry,
		patch: Partial<SyncCollectionState<unknown>> = {}
	) => {
		rebuild(entry, patch);
		notify(entry);
	};

	const applyDiffToConfirmed = (
		entry: Entry,
		diff: { added: unknown[]; removed: unknown[]; changed: unknown[] }
	) => {
		for (const row of diff.removed) {
			entry.confirmed.delete(entry.key(row));
		}
		for (const row of diff.added) {
			entry.confirmed.set(entry.key(row), row);
		}
		for (const row of diff.changed) {
			entry.confirmed.set(entry.key(row), row);
		}
	};

	const settlePending = (mutationId: number) => {
		const mutation = mutationOwner.get(mutationId);
		mutationOwner.delete(mutationId);
		if (mutation === undefined) {
			return undefined;
		}
		const index = pending.findIndex((item) => item === mutation);
		if (index === -1) {
			return undefined;
		}
		pending.splice(index, 1);
		if (mutation.operationId !== undefined) {
			const timer = retryTimers.get(mutation.operationId);
			if (timer !== undefined) clearTimeout(timer);
			retryTimers.delete(mutation.operationId);
		}
		updateStatus();
		return mutation;
	};

	const reportStorageError = (error: unknown) => {
		durable?.onError?.(error);
		options.onError?.(error);
	};
	let localWriteTail: Promise<void> = Promise.resolve();
	const queueLocalWrite = <R>(run: () => Promise<R>): Promise<R> => {
		const next = localWriteTail.then(run);
		localWriteTail = next.then(
			() => undefined,
			(error) => reportStorageError(error)
		);
		return next;
	};

	const persistEntries = (affected: Iterable<Entry>) => {
		if (durable === undefined) return;
		const snapshots = new Map<string, LocalCollectionRecord>();
		for (const entry of affected) {
			snapshots.set(entry.localKey, {
				rows: [...entry.confirmed.values()],
				version: entry.appliedVersion,
				cursor: entry.cursor,
				collection: entry.collection,
				params: entry.params,
				...(entry.headlessKey ? { headlessKey: entry.headlessKey } : {})
			});
		}
		void queueLocalWrite(() =>
			durable.store.transaction(
				durable.namespace,
				'readwrite',
				async (tx) => {
					for (const [key, record] of snapshots) {
						await tx.putCollection(key, record);
					}
				}
			)
		).catch(() => {});
	};

	const recomputeMutationEntries = (mutation: PendingMutation) => {
		const keys = new Set([
			mutation.ownerKey,
			...mutation.optimisticOperations.map(
				(operation) => operation.collection
			)
		]);
		for (const entry of entries.values()) {
			if (keys.has(entry.localKey)) recompute(entry);
		}
	};
	let sendMutate: (mutation: PendingMutation) => void;

	const finishPending = (
		mutationId: number,
		result: unknown,
		error?: Error
	) => {
		const mutation = settlePending(mutationId);
		if (mutation === undefined) return;
		recomputeMutationEntries(mutation);
		if (error === undefined) mutation.resolve?.(result);
		else mutation.reject?.(error);
	};

	const finishDurablePending = (
		mutationId: number,
		echoedOperationId: string | undefined,
		result: unknown,
		error?: Error
	) => {
		const mutation = mutationOwner.get(mutationId);
		if (mutation?.operationId === undefined || durable === undefined) {
			finishPending(mutationId, result, error);
			return;
		}
		if (echoedOperationId !== mutation.operationId) {
			reportStorageError(
				new Error(
					`Durable mutation acknowledgment identity mismatch for ${mutation.operationId}`
				)
			);
			return;
		}
		void queueLocalWrite(() =>
			durable.store.transaction(durable.namespace, 'readwrite', (tx) =>
				tx.deleteMutation(mutation.operationId!)
			)
		)
			.then(() => finishPending(mutationId, result, error))
			.catch(() => {});
	};

	const deadLetterPending = (
		mutationId: number,
		rejection: SyncMutationRejection
	) => {
		const mutation = mutationOwner.get(mutationId);
		if (mutation?.operationId === undefined || durable === undefined) {
			finishPending(
				mutationId,
				undefined,
				new SyncMutationRejectedError(rejection, mutation?.operationId)
			);
			return;
		}
		const deadLetteredAt = Date.now();
		void queueLocalWrite(() =>
			durable.store.transaction(
				durable.namespace,
				'readwrite',
				async (tx) => {
					const current = await tx.getMutation(mutation.operationId!);
					if (current === undefined) return;
					const record: LocalMutationRecord = {
						...current,
						attempts: mutation.attempts,
						deadLetteredAt,
						lastError: rejection.message,
						rejection,
						state: 'dead-letter'
					};
					delete record.nextAttemptAt;
					await tx.putMutation(record);
					deadLetters.set(record.operationId, record);
				}
			)
		)
			.then(() => {
				updateStatus({ lastError: rejection.message });
				finishPending(
					mutationId,
					undefined,
					new SyncMutationRejectedError(
						rejection,
						mutation.operationId
					)
				);
			})
			.catch(() => {});
	};

	const retryRejectedPending = (
		mutation: PendingMutation,
		rejection: SyncMutationRejection
	) => {
		if (mutation.operationId === undefined || durable === undefined) {
			deadLetterPending(mutation.mutationId, rejection);
			return;
		}
		if (mutation.attempts >= maxAttempts) {
			deadLetterPending(mutation.mutationId, rejection);
			return;
		}
		const delay = Math.max(
			0,
			rejection.retryAfterMs ?? retryBackoff(mutation.attempts)
		);
		mutation.nextAttemptAt = Date.now() + delay;
		void queueLocalWrite(() =>
			durable.store.transaction(
				durable.namespace,
				'readwrite',
				async (tx) => {
					const record = await tx.getMutation(mutation.operationId!);
					if (record === undefined) return;
					await tx.putMutation({
						...record,
						attempts: mutation.attempts,
						lastError: rejection.message,
						nextAttemptAt: mutation.nextAttemptAt,
						rejection,
						state: 'pending'
					});
				}
			)
		)
			.then(() => {
				updateStatus({ lastError: rejection.message });
				sendMutate(mutation);
			})
			.catch(() => {});
	};

	const resolveConflictedPending = (
		mutation: PendingMutation,
		rejection: SyncMutationRejection
	): boolean => {
		const policy = mutation.conflictPolicy;
		if (!policy || policy.strategy === 'manual') return false;
		const lastConflictAt = Date.now();
		if (policy.strategy === 'server-wins') {
			void queueLocalWrite(() =>
				durable === undefined || mutation.operationId === undefined
					? Promise.resolve()
					: durable.store.transaction(
							durable.namespace,
							'readwrite',
							(tx) => tx.deleteMutation(mutation.operationId!)
						)
			)
				.then(() => {
					updateStatus({
						automaticResolutions:
							clientStatus.automaticResolutions + 1,
						lastConflictAt,
						lastError: rejection.message
					});
					finishPending(
						mutation.mutationId,
						undefined,
						new SyncMutationRejectedError(
							rejection,
							mutation.operationId
						)
					);
				})
				.catch(() => {});
			return true;
		}
		const conflictAttempts = mutation.conflictAttempts ?? 0;
		if (conflictAttempts >= (policy.maxAttempts ?? 1)) return false;
		mutation.conflictAttempts = conflictAttempts + 1;
		mutation.nextAttemptAt = undefined;
		void queueLocalWrite(() =>
			durable === undefined || mutation.operationId === undefined
				? Promise.resolve()
				: durable.store.transaction(
						durable.namespace,
						'readwrite',
						async (tx) => {
							const record = await tx.getMutation(
								mutation.operationId!
							);
							if (record === undefined) return;
							await tx.putMutation({
								...record,
								attempts: mutation.attempts,
								conflictAttempts: mutation.conflictAttempts,
								lastError: rejection.message,
								rejection,
								state: 'pending'
							});
						}
					)
		)
			.then(() => {
				updateStatus({
					automaticResolutions: clientStatus.automaticResolutions + 1,
					lastConflictAt,
					lastError: rejection.message
				});
				sendMutate(mutation);
			})
			.catch(() => {});
		return true;
	};

	const applyFrame = (frame: ServerFrame) => {
		updateStatus({ connection: 'online' });
		if (frame.type === 'snapshot') {
			const entry = entries.get(frame.id);
			if (entry === undefined) {
				return;
			}
			entry.confirmed.clear();
			for (const row of frame.rows) {
				entry.confirmed.set(entry.key(row), row);
			}
			if (frame.version !== undefined) {
				entry.appliedVersion = frame.version;
			}
			if (frame.cursor !== undefined) {
				entry.cursor = frame.cursor;
			}
			persistEntries([entry]);
			recompute(entry, { status: 'ready', error: undefined });
			updateStatus({ lastSuccessfulPullAt: Date.now() });
		} else if (frame.type === 'diff') {
			const entry = entries.get(frame.id);
			if (entry === undefined) {
				return;
			}
			applyDiffToConfirmed(entry, frame);
			if (frame.version !== undefined) {
				entry.appliedVersion = Math.max(
					entry.appliedVersion,
					frame.version
				);
			}
			if (frame.cursor !== undefined) {
				entry.cursor = frame.cursor;
			}
			persistEntries([entry]);
			recompute(entry);
			updateStatus({ lastSuccessfulPullAt: Date.now() });
		} else if (frame.type === 'frame') {
			// The consistent frame: update every affected collection's confirmed
			// state first, then notify — so no listener observes a partial batch.
			const affected = new Set<Entry>();
			for (const diff of frame.diffs) {
				const entry = entries.get(diff.id);
				if (entry === undefined) {
					continue;
				}
				applyDiffToConfirmed(entry, diff);
				if (frame.version !== undefined) {
					entry.appliedVersion = Math.max(
						entry.appliedVersion,
						frame.version
					);
				}
				if (frame.cursor !== undefined) {
					entry.cursor = frame.cursor;
				}
				// Update state now, but defer notifying until every collection in
				// the frame is updated — so no listener observes a partial batch.
				rebuild(entry);
				affected.add(entry);
			}
			persistEntries(affected);
			for (const entry of affected) {
				notify(entry);
			}
			updateStatus({ lastSuccessfulPullAt: Date.now() });
		} else if (frame.type === 'error') {
			if (frame.id !== undefined) {
				const entry = entries.get(frame.id);
				if (entry !== undefined) {
					recompute(entry, { error: frame.message });
				}
			}
			options.onError?.(frame.message);
			updateStatus({ lastError: String(frame.message) });
		} else if (frame.type === 'ack') {
			updateStatus({ lastSuccessfulPushAt: Date.now() });
			finishDurablePending(
				frame.mutationId,
				frame.operationId,
				frame.result
			);
		} else if (frame.type === 'reject') {
			const mutation = mutationOwner.get(frame.mutationId);
			if (
				mutation?.operationId !== undefined &&
				frame.operationId !== mutation.operationId
			) {
				reportStorageError(
					new Error(
						`Durable mutation rejection identity mismatch for ${mutation.operationId}`
					)
				);
				return;
			}
			const rejection: SyncMutationRejection = frame.rejection ?? {
				kind: 'permanent',
				message: String(frame.message)
			};
			if (
				rejection.kind === 'conflict' &&
				mutation !== undefined &&
				resolveConflictedPending(mutation, rejection)
			) {
				return;
			}
			if (rejection.kind === 'retryable' && mutation !== undefined) {
				retryRejectedPending(mutation, rejection);
			} else {
				deadLetterPending(frame.mutationId, rejection);
			}
		}
	};

	const wsSend = (payload: string | ArrayBufferLike | Uint8Array) => {
		// Native WebSocket.send accepts string | ArrayBufferLike | Blob | ArrayBufferView.
		socket?.send(payload as string);
	};

	const scheduleReconnect = () => {
		if (closed || reconnectMs <= 0 || reconnectTimer !== undefined) return;
		reconnectTimer = setTimeout(connect, reconnectBackoff.nextDelay());
	};

	// Preserve only the existing read lease. Never retry the failed operation.
	const policyFailure = (error: unknown, ws: typeof socket) => {
		if (closed) return;
		if (!(error instanceof SyncPolicyUnavailable) || !session?.valid())
			return close();
		if (socket !== ws) return;
		if (ws) {
			socket = undefined;
			connected = false;
			try {
				ws.close();
			} catch {}
		}
		if (!closed) {
			updateStatus({ connection: 'offline' });
			scheduleReconnect();
		}
	};

	const sendSubscribe = (entry: Entry) => {
		if (!session) return emitSubscribe(entry);
		const ws = socket;
		void session
			.check('connect')
			.then(() => {
				if (socket === ws && connected && !entry.closed && !closed)
					emitSubscribe(entry);
			})
			.catch((error) => policyFailure(error, ws));
	};
	const emitSubscribe = (entry: Entry) => {
		// 1.18.0: prefer the opaque cursor (cross-instance resume) when
		// the server has surfaced one; fall back to the numeric appliedVersion
		// for pre-1.17 servers or before any cursor has arrived.
		const since: number | string | undefined =
			entry.cursor ??
			(entry.appliedVersion > 0 ? entry.appliedVersion : undefined);
		wsSend(
			wire({
				type: 'subscribe',
				id: entry.id,
				collection: entry.collection,
				params: entry.params,
				since
			})
		);
	};

	sendMutate = (mutation: PendingMutation) => {
		if (mutation.nextAttemptAt !== undefined) {
			const delay = mutation.nextAttemptAt - Date.now();
			if (delay > 0 && mutation.operationId !== undefined) {
				if (!retryTimers.has(mutation.operationId)) {
					const timer = setTimeout(() => {
						retryTimers.delete(mutation.operationId!);
						mutation.nextAttemptAt = undefined;
						sendMutate(mutation);
					}, delay);
					retryTimers.set(mutation.operationId, timer);
				}
				return;
			}
			mutation.nextAttemptAt = undefined;
		}
		if (!connected) return;
		if (session && durable && mutation.operationId) {
			if (mutation.sending || closed) return;
			mutation.sending = true;
			const ws = socket;
			void (async () => {
				const operationId = mutation.operationId!;
				const row = await durable.store.transaction(
					durable.namespace,
					'readonly',
					(tx) => tx.getMutation(operationId)
				);
				if (
					!row ||
					row.name !== mutation.name ||
					JSON.stringify(row.args) !== JSON.stringify(mutation.args)
				)
					throw Error('Sync mutation missing or changed');
				if (row.attempts >= maxAttempts) {
					if (row.claim && row.claim.until <= Date.now())
						await durable.store.transaction(
							durable.namespace,
							'readwrite',
							(tx) => holdSyncOperation(tx, row)
						);
					throw Error('Sync attempt limit');
				}
				await session.check('dispatch', row);
				if (
					closed ||
					!connected ||
					socket !== ws ||
					!pending.includes(mutation)
				)
					return;
				const claimed = await durable.store.transaction(
					durable.namespace,
					'readwrite',
					(tx) => claimSyncOperation(tx, session, row)
				);
				if (!claimed) {
					if (
						row.claim &&
						row.claim.retry &&
						session.retry &&
						row.claim.until > Date.now() &&
						!row.held
					) {
						mutation.nextAttemptAt = row.claim.until;
						sendMutate(mutation);
						return;
					}
					throw Error('Sync mutation unavailable or requires review');
				}
				mutation.claimed = claimed;
				mutation.attempts = claimed.attempts;
				await session.check('dispatch', claimed);
				const current = await durable.store.transaction(
					durable.namespace,
					'readonly',
					(tx) => tx.getMutation(operationId)
				);
				if (
					!current ||
					current.claim?.id !== claimed.claim!.id ||
					current.held ||
					current.claim!.until <= Date.now()
				)
					throw Error('Stale Sync claim');
				if (
					!closed &&
					connected &&
					socket === ws &&
					pending.includes(mutation) &&
					session.valid()
				) {
					ws?.send(
						wire({
							type: 'mutate',
							mutationId: mutation.mutationId,
							operationId,
							name: claimed.name,
							args: claimed.args
						}) as string
					);
				}
			})()
				.catch((error) => {
					finishPending(mutation.mutationId, undefined, error);
				})
				.finally(() => {
					mutation.sending = false;
					if (
						!closed &&
						connected &&
						socket !== ws &&
						pending.includes(mutation)
					)
						sendMutate(mutation);
				});
			return;
		}
		const payload = serializer.encodeClient({
			type: 'mutate',
			mutationId: mutation.mutationId,
			operationId: mutation.operationId,
			name: mutation.name,
			args: mutation.args
		});
		if (durable === undefined || mutation.operationId === undefined) {
			mutation.sent = true;
			wsSend(payload);
			return;
		}
		if (mutation.sending) return;
		mutation.sending = true;
		mutation.attempts += 1;
		const targetSocket = socket;
		void queueLocalWrite(() =>
			durable.store.transaction(
				durable.namespace,
				'readwrite',
				async (tx) => {
					const record = await tx.getMutation(mutation.operationId!);
					if (record !== undefined) {
						await tx.putMutation({
							...record,
							attempts: mutation.attempts,
							state: 'pending',
							nextAttemptAt: undefined
						});
					}
				}
			)
		)
			.catch(() => {})
			.finally(() => {
				mutation.sending = false;
				if (
					connected &&
					socket === targetSocket &&
					pending.includes(mutation)
				) {
					targetSocket?.send(payload as string);
				}
			});
	};

	const initializeDurable = async () => {
		if (session) await session.check('read');
		if (durable === undefined) return;
		installationId = await ensureSyncInstallationId(
			durable.store,
			durable.namespace,
			durable.createId
		);
		const records = await durable.store.transaction(
			durable.namespace,
			'readonly',
			(tx) => tx.listMutations()
		);
		if (closed) return;
		for (const record of records) {
			if (
				session &&
				record.claim &&
				record.claim.until <= Date.now() &&
				!record.held &&
				(!session.retry || !record.claim.retry)
			) {
				await durable.store.transaction(
					durable.namespace,
					'readwrite',
					(tx) => holdSyncOperation(tx, record)
				);
				record.held = true;
				record.state = 'dead-letter';
			}
			if (session && record.claim && !record.claim.retry && !record.held)
				continue;
			if (record.state === 'dead-letter') {
				deadLetters.set(record.operationId, record);
				continue;
			}
			mutationSeq += 1;
			const mutation: PendingMutation = {
				mutationId: mutationSeq,
				operationId: record.operationId,
				ownerKey:
					record.owner ?? record.optimistic[0]?.collection ?? '',
				name: record.name,
				args: record.args,
				optimisticOperations: record.optimistic,
				inverse: record.inverse,
				attempts: record.attempts,
				createdAt: record.createdAt,
				conflictAttempts: record.conflictAttempts,
				conflictPolicy: record.conflictPolicy,
				nextAttemptAt: record.nextAttemptAt,
				supersedesOperationId: record.supersedesOperationId
			};
			pending.push(mutation);
			mutationOwner.set(mutation.mutationId, mutation);
		}
		updateStatus();
	};

	const durableReady =
		durable === undefined
			? Promise.resolve()
			: initializeDurable().catch((error) => {
					reportStorageError(error);
					throw error;
				});

	const hydrateEntry = async (entry: Entry) => {
		if (durable === undefined) return;
		await durableReady;
		const record = await durable.store.transaction(
			durable.namespace,
			'readonly',
			(tx) => tx.getCollection(entry.localKey)
		);
		if (closed || entry.closed) return;
		if (
			session &&
			record &&
			(record.collection !== entry.collection ||
				JSON.stringify(record.params) !== JSON.stringify(entry.params))
		)
			throw Error('Sync collection binding mismatch');
		if (entry.closed || record === undefined) {
			if (!entry.closed) recompute(entry);
			return;
		}
		entry.confirmed.clear();
		for (const row of record.rows) {
			entry.confirmed.set(entry.key(row), row);
		}
		entry.appliedVersion = record.version;
		entry.cursor = record.cursor;
		recompute(entry);
	};

	let opening = false;
	const connect = () => {
		reconnectTimer = undefined;
		if (!session) return openSocket();
		if (opening || closed) return;
		opening = true;
		void session
			.check('connect')
			.then(() =>
				session.store.transaction(
					session.namespace,
					'readonly',
					async () => {}
				)
			)
			.then(() => {
				opening = false;
				openSocket();
			})
			.catch((error) => {
				opening = false;
				policyFailure(error, undefined);
			});
	};
	const openSocket = () => {
		if (closed) {
			return;
		}
		reconnectTimer = undefined;
		updateStatus({ connection: 'connecting' });
		const ws = new Impl(
			socketTicket
				? ticketAuthenticatedSocketUrl(options.url)
				: options.url
		);
		socket = ws;
		const sendInitialFrames = () => {
			if (socket !== ws || closed) return;
			if (socketTicket) {
				void socketTicket()
					.then((ticket) => {
						if (socket !== ws || closed) return;
						wsSend(
							serializer.encodeClient({
								type: 'authenticate',
								ticket
							})
						);
						connected = true;
						for (const entry of entries.values())
							sendSubscribe(entry);
						for (const mutation of pending) sendMutate(mutation);
					})
					.catch((error) => {
						options.onError?.(error);
						updateStatus({ lastError: String(error) });
						ws.close();
					});
				return;
			}
			connected = true;
			for (const entry of entries.values()) {
				sendSubscribe(entry);
			}
			for (const mutation of pending) sendMutate(mutation);
		};
		ws.onopen = () => {
			if (durable === undefined) {
				sendInitialFrames();
				return;
			}
			void Promise.all(
				[...entries.values()].map((entry) => entry.hydrated)
			)
				.then(() => session?.check('connect'))
				.then(sendInitialFrames)
				.catch((error) => {
					if (session) return policyFailure(error, ws);
					reportStorageError(error);
					ws.close();
				});
		};
		let incoming = Promise.resolve();
		ws.onmessage = (event) => {
			if (closed || ws !== socket) return;
			try {
				const decoded = serializer.decode(event.data);
				if (decoded !== null && typeof decoded === 'object') {
					if (session) {
						if (
							Reflect.get(decoded, 'sessionKey') !== session.key
						) {
							close();
							return;
						}
						incoming = incoming
							.then(async () => {
								if (closed || ws !== socket) return;
								await session.check('commit');
								await session.store.transaction(
									session.namespace,
									'readonly',
									async () => {}
								);
								if (closed || ws !== socket) return;
								const frame = decoded as ServerFrame;
								if (
									frame.type === 'ack' ||
									frame.type === 'reject'
								) {
									const m = mutationOwner.get(
											frame.mutationId
										),
										row = m?.claimed;
									if (
										!m ||
										!row ||
										frame.operationId !== row.operationId
									)
										return;
									await session.store.transaction(
										session.namespace,
										'readwrite',
										async (tx) => {
											const current =
												await tx.getMutation(
													row.operationId
												);
											if (
												!current ||
												current.held ||
												current.claim?.id !==
													row.claim?.id
											)
												throw Error(
													'Sync claim changed'
												);
											if (frame.type === 'ack')
												await tx.deleteMutation(
													row.operationId
												);
											else
												await holdSyncOperation(
													tx,
													row
												);
										}
									);
									finishPending(
										frame.mutationId,
										frame.type === 'ack'
											? frame.result
											: undefined,
										frame.type === 'reject'
											? Error(
													'Sync mutation requires review'
												)
											: undefined
									);
									return;
								}
								if (frame.type === 'error' && frame.id) {
									const entry = entries.get(frame.id);
									if (entry) {
										entry.confirmed.clear();
										entry.appliedVersion = 0;
										entry.cursor = undefined;
										persistEntries([entry]);
										entry.state = {
											data: [],
											status: 'closed',
											error: 'Sync subscription ended'
										};
										notify(entry);
										entry.closed = true;
										entries.delete(frame.id);
									}
									return;
								}
								applyFrame(frame);
							})
							.catch((error) => policyFailure(error, ws));
						return;
					}
					applyFrame(decoded as ServerFrame);
					if (
						hasReconnectHealthyFrameType(decoded, serverFrameTypes)
					) {
						reconnectBackoff.markHealthy();
					}
				}
			} catch {
				// ignore unparseable frames
			}
		};
		ws.onclose = (event) => {
			if (socket !== ws || closed) return;
			if (session && event?.code === 4401) return close();
			socket = undefined;
			connected = false;
			if (closed) {
				return;
			}
			for (const m of [...pending])
				if (m.sent && !m.operationId)
					finishPending(
						m.mutationId,
						undefined,
						Error('Sync outcome unknown')
					);
			updateStatus({ connection: 'offline' });
			if (immediateReconnect) {
				immediateReconnect = false;
				connect();
				return;
			}
			scheduleReconnect();
		};
	};

	if (durable === undefined) connect();
	else void durableReady.then(connect).catch(() => {});

	const normalizeOptimisticOperations = <T>(
		ownerKey: string,
		operations: SerializableOptimisticOperation<T>[] | undefined
	): LocalOptimisticOperation[] =>
		(operations ?? []).map((operation) =>
			operation.type === 'delete'
				? {
						type: 'delete',
						collection: operation.collection ?? ownerKey,
						key: operation.key
					}
				: {
						type: operation.type,
						collection: operation.collection ?? ownerKey,
						row: operation.row
					}
		);

	const captureInverse = (
		operations: LocalOptimisticOperation[]
	): LocalOptimisticOperation[] => {
		const working = new Map<string, Map<RowKey, unknown>>();
		const entryFor = (localKey: string) => {
			const entry = [...entries.values()].find(
				(item) => item.localKey === localKey
			);
			if (entry === undefined) {
				throw new Error(
					`Durable optimistic operation targets unopened collection "${localKey}"`
				);
			}
			let rows = working.get(localKey);
			if (rows === undefined) {
				rows = new Map(
					entry.state.data.map((row) => [entry.key(row), row])
				);
				working.set(localKey, rows);
			}
			return { entry, rows };
		};
		const inverse: LocalOptimisticOperation[] = [];
		for (const operation of operations) {
			const { entry, rows } = entryFor(operation.collection);
			if (operation.type === 'delete') {
				const existing = rows.get(operation.key);
				if (existing !== undefined) {
					inverse.unshift({
						type: 'insert',
						collection: operation.collection,
						row: existing
					});
				}
				rows.delete(operation.key);
				continue;
			}
			const rowKey = entry.key(operation.row);
			const existing = rows.get(rowKey);
			inverse.unshift(
				existing === undefined
					? {
							type: 'delete',
							collection: operation.collection,
							key: rowKey
						}
					: {
							type: 'update',
							collection: operation.collection,
							row: existing
						}
			);
			rows.set(rowKey, operation.row);
		}
		return inverse;
	};

	const collection = <T>(
		handleOptions: SyncCollectionHandleOptions<T>
	): SyncCollectionHandle<T> => {
		if (closed) throw Error('Sync client closed');
		if (session)
			handleOptions = {
				...handleOptions,
				params: structuredClone(handleOptions.params)
			};
		const entryId = `c${nextEntryId}`;
		nextEntryId += 1;
		const localKey =
			handleOptions.localKey ??
			defaultLocalKey(handleOptions.collection, handleOptions.params);
		if (
			session &&
			[...entries.values()].some(
				(e) =>
					e.localKey === localKey &&
					(e.collection !== handleOptions.collection ||
						JSON.stringify(e.params) !==
							JSON.stringify(handleOptions.params))
			)
		)
			throw Error('Conflicting Sync descriptor');
		if (localKey.length === 0) {
			throw new Error('Sync collection localKey must not be empty');
		}
		const entry: Entry = {
			id: entryId,
			localKey,
			collection: handleOptions.collection,
			params: handleOptions.params,
			key:
				(handleOptions.key as ((row: unknown) => RowKey) | undefined) ??
				((row: unknown) => (row as { id: RowKey }).id),
			headlessKey: handleOptions.key === undefined ? 'id' : undefined,
			confirmed: new Map(),
			state: { data: [], status: 'connecting', error: undefined },
			listeners: new Set(),
			appliedVersion: 0,
			cursor: undefined,
			closed: false,
			hydrated: Promise.resolve()
		};
		entries.set(entryId, entry);
		entry.hydrated = hydrateEntry(entry);
		void entry.hydrated.catch(() => {
			if (session) close();
		});
		if (connected)
			void entry.hydrated
				.then(() => sendSubscribe(entry))
				.catch(reportStorageError);

		return {
			get: () => {
				if (session && !session.valid()) close();
				return entry.state as SyncCollectionState<T>;
			},
			subscribe: (listener) => {
				const typed = listener as (
					state: SyncCollectionState<unknown>
				) => void;
				if (closed || entry.closed || (session && !session.valid())) {
					listener({ data: [], status: 'closed', error: undefined });
					return () => {};
				}
				entry.listeners.add(typed);
				listener(entry.state as SyncCollectionState<T>);
				return () => {
					entry.listeners.delete(typed);
				};
			},
			mutate: <R = unknown>(mutateOptions: MutateOptions<T>) =>
				new Promise<R>((resolve, reject) => {
					if (closed || entry.closed)
						throw Error('Closed Sync handle');
					if (session)
						mutateOptions = {
							...mutateOptions,
							args: structuredClone(mutateOptions.args),
							optimisticOperations: structuredClone(
								mutateOptions.optimisticOperations
							)
						};
					const addPending = (
						operationId: string | undefined,
						optimisticOperations: LocalOptimisticOperation[],
						inverse: LocalOptimisticOperation[],
						createdAt = Date.now(),
						conflictPolicy?: SyncLocalConflictPolicy
					) => {
						if (closed || entry.closed)
							throw Error('Closed Sync handle');
						mutationSeq += 1;
						const mutation: PendingMutation = {
							mutationId: mutationSeq,
							operationId,
							ownerKey: entry.localKey,
							name: mutateOptions.name,
							args: mutateOptions.args,
							optimistic: mutateOptions.optimistic as
								| ((draft: OptimisticDraft<unknown>) => void)
								| undefined,
							optimisticOperations,
							inverse,
							attempts: 0,
							createdAt,
							conflictPolicy,
							resolve: (result) => resolve(result as R),
							reject
						};
						pending.push(mutation);
						mutationOwner.set(mutation.mutationId, mutation);
						updateStatus();
						recomputeMutationEntries(mutation);
						sendMutate(mutation);
					};

					if (durable === undefined) {
						const optimisticOperations =
							normalizeOptimisticOperations(
								entry.localKey,
								mutateOptions.optimisticOperations
							);
						const inverse = captureInverse(optimisticOperations);
						addPending(undefined, optimisticOperations, inverse);
						return;
					}

					void (async () => {
						await entry.hydrated;
						const optimisticOperations =
							normalizeOptimisticOperations(
								entry.localKey,
								mutateOptions.optimisticOperations
							);
						const inverse = captureInverse(optimisticOperations);
						await durableReady;
						const operationId = createSyncOperationId(
							installationId!,
							session?.id ?? durable.createId
						);
						const createdAt = Date.now();
						if (session)
							await session.check('enqueue', {
								operationId,
								name: mutateOptions.name,
								args: mutateOptions.args,
								attempts: 0,
								createdAt,
								optimistic: [],
								inverse: []
							});
						if (closed || entry.closed)
							throw Error('Closed Sync handle');
						const stored = await queueLocalWrite(() =>
							durable.store.transaction(
								durable.namespace,
								'readwrite',
								async (tx) => {
									const conflictPolicy =
										tx.resolveMutationPolicy?.(
											mutateOptions.name
										)?.conflict;
									const record: LocalMutationRecord = {
										operationId,
										owner: entry.localKey,
										name: mutateOptions.name,
										args: mutateOptions.args,
										optimistic: optimisticOperations,
										inverse,
										createdAt,
										attempts: 0,
										state: 'pending',
										...(conflictPolicy
											? { conflictPolicy }
											: {})
									};
									if (
										session &&
										(await tx.getMutation(operationId))
									)
										throw Error('Duplicate Sync operation');
									const draft = Reflect.get(
										mutateOptions,
										draftKey
									);
									if (session && draft !== undefined) {
										const staged =
											await tx.getMutation(draft);
										if (
											!staged?.held ||
											staged.review ||
											staged.name !== record.name ||
											JSON.stringify(staged.args) !==
												JSON.stringify(record.args)
										)
											throw Error('Edit binding changed');
										await tx.deleteMutation(draft);
									}
									await tx.putMutation(record);
									if (
										session &&
										!(await tx.getMutation(operationId))
									)
										throw Error(
											'Sync persistence unavailable'
										);
									return record;
								}
							)
						);
						addPending(
							operationId,
							optimisticOperations,
							inverse,
							createdAt,
							stored.conflictPolicy
						);
					})().catch(reject);
				}),
			close: () => {
				if (entry.closed) {
					return;
				}
				clearEntry(entry);
				entries.delete(entryId);
				if (connected) {
					wsSend(
						serializer.encodeClient({
							type: 'unsubscribe',
							id: entryId
						})
					);
				}
			}
		};
	};

	const listDeadLetters = async (): Promise<LocalMutationRecord[]> => {
		if (durable === undefined) return [];
		await durableReady;
		return [...deadLetters.values()]
			.sort((a, b) => a.createdAt - b.createdAt)
			.map((record) => structuredClone(record));
	};

	const retryDeadLetter = async (operationId: string): Promise<void> => {
		if (session) throw Error('Use reviewed recovery');
		if (durable === undefined) {
			throw new Error('Dead-letter retry requires a durable Sync client');
		}
		await durableReady;
		if (closed)
			throw new Error('Cannot retry a dead letter on a closed client');
		const record = await queueLocalWrite(() =>
			durable.store.transaction(
				durable.namespace,
				'readwrite',
				async (tx) => {
					const current = await tx.getMutation(operationId);
					if (current?.state !== 'dead-letter') {
						throw new Error(
							`Unknown Sync dead letter "${operationId}"`
						);
					}
					const next: LocalMutationRecord = {
						...current,
						attempts: 0,
						state: 'pending'
					};
					delete next.deadLetteredAt;
					delete next.lastError;
					delete next.nextAttemptAt;
					delete next.rejection;
					await tx.putMutation(next);
					return next;
				}
			)
		);
		deadLetters.delete(operationId);
		mutationSeq += 1;
		const mutation: PendingMutation = {
			args: record.args,
			attempts: 0,
			createdAt: record.createdAt,
			conflictAttempts: record.conflictAttempts,
			conflictPolicy: record.conflictPolicy,
			inverse: record.inverse,
			mutationId: mutationSeq,
			name: record.name,
			operationId: record.operationId,
			optimisticOperations: record.optimistic,
			ownerKey: record.owner ?? record.optimistic[0]?.collection ?? ''
		};
		pending.push(mutation);
		mutationOwner.set(mutation.mutationId, mutation);
		recomputeMutationEntries(mutation);
		updateStatus();
		sendMutate(mutation);
	};

	const rebaseDeadLetter = async (
		operationId: string,
		args: unknown
	): Promise<string> => {
		if (session) throw Error('Use reviewed recovery');
		if (durable === undefined)
			throw new Error(
				'Dead-letter rebase requires a durable Sync client'
			);
		await durableReady;
		if (closed)
			throw new Error('Cannot rebase a dead letter on a closed client');
		const nextOperationId = createSyncOperationId(
			installationId!,
			durable.createId
		);
		const record = await queueLocalWrite(() =>
			durable.store.transaction(
				durable.namespace,
				'readwrite',
				async (tx) => {
					const current = await tx.getMutation(operationId);
					if (current?.state !== 'dead-letter')
						throw new Error(
							`Unknown Sync dead letter "${operationId}"`
						);
					const next: LocalMutationRecord = {
						...current,
						args,
						attempts: 0,
						conflictAttempts: 0,
						createdAt: Date.now(),
						operationId: nextOperationId,
						state: 'pending',
						supersedesOperationId: operationId
					};
					delete next.deadLetteredAt;
					delete next.lastError;
					delete next.nextAttemptAt;
					delete next.rejection;
					await tx.deleteMutation(operationId);
					await tx.putMutation(next);
					return next;
				}
			)
		);
		deadLetters.delete(operationId);
		mutationSeq += 1;
		const mutation: PendingMutation = {
			args: record.args,
			attempts: 0,
			conflictAttempts: 0,
			conflictPolicy: record.conflictPolicy,
			createdAt: record.createdAt,
			inverse: record.inverse,
			mutationId: mutationSeq,
			name: record.name,
			operationId: record.operationId,
			optimisticOperations: record.optimistic,
			ownerKey: record.owner ?? record.optimistic[0]?.collection ?? '',
			supersedesOperationId: operationId
		};
		pending.push(mutation);
		mutationOwner.set(mutation.mutationId, mutation);
		recomputeMutationEntries(mutation);
		updateStatus();
		sendMutate(mutation);
		return nextOperationId;
	};

	const discardDeadLetter = async (operationId: string): Promise<void> => {
		if (session) throw Error('Use reviewed recovery');
		if (durable === undefined) {
			throw new Error(
				'Dead-letter discard requires a durable Sync client'
			);
		}
		await durableReady;
		if (!deadLetters.has(operationId)) {
			throw new Error(`Unknown Sync dead letter "${operationId}"`);
		}
		await queueLocalWrite(() =>
			durable.store.transaction(durable.namespace, 'readwrite', (tx) =>
				tx.deleteMutation(operationId)
			)
		);
		deadLetters.delete(operationId);
		updateStatus();
	};

	const subscribeStatus = (listener: (status: SyncClientStatus) => void) => {
		statusListeners.add(listener);
		listener(snapshotStatus());
		return () => {
			statusListeners.delete(listener);
		};
	};

	const flush = async ({ timeoutMs = 10_000 }: SyncFlushOptions = {}) => {
		if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
			throw new TypeError(
				'Sync flush timeoutMs must be a non-negative number'
			);
		}
		await durableReady;
		if (pending.length === 0) {
			return {
				deadLetters: deadLetters.size,
				pending: 0,
				timedOut: false
			};
		}
		if (!connected) reconnect();
		const timedOut = await new Promise<boolean>((resolve) => {
			let settled = false;
			let remove: () => void = () => undefined;
			const timer = setTimeout(() => {
				if (settled) return;
				settled = true;
				remove();
				resolve(true);
			}, timeoutMs);
			remove = subscribeStatus((current) => {
				if (settled || current.pending > 0) return;
				settled = true;
				clearTimeout(timer);
				remove();
				resolve(false);
			});
		});
		return {
			deadLetters: deadLetters.size,
			pending: pending.length,
			timedOut
		};
	};

	let removeRuntimeClient: (() => void) | undefined;
	let removeInspectionClient: (() => void) | undefined;
	const clearEntry = (e: Entry) => {
		e.closed = true;
		e.confirmed.clear();
		e.state = { data: [], status: 'closed', error: undefined };
		for (const listener of e.listeners) {
			try {
				listener(e.state);
			} catch {}
		}
		e.listeners.clear();
	};
	const close = () => {
		if (closed) return;
		closed = true;
		connected = false;
		session?.signal.removeEventListener('abort', close);
		for (const entry of entries.values()) clearEntry(entry);
		for (const m of pending) m.reject?.(Error('Sync client closed'));
		deadLetters.clear();
		if (reconnectTimer !== undefined) {
			clearTimeout(reconnectTimer);
		}
		try {
			socket?.close();
		} catch {}
		for (const timer of retryTimers.values()) clearTimeout(timer);
		retryTimers.clear();
		entries.clear();
		mutationOwner.clear();
		pending.length = 0;
		updateStatus({ connection: 'closed' });
		statusListeners.clear();
		removeRuntimeClient?.();
		removeRuntimeClient = undefined;
		removeInspectionClient?.();
		removeInspectionClient = undefined;
	};

	const disconnect = () => {
		// Force-close the WS without tearing down state. The existing
		// `ws.onclose` handler schedules a reconnect via the auto-reconnect
		// loop (unless the whole client has been `close()`d). Each entry's
		// `appliedVersion` survives, so the resumed subscribe carries `since`
		// and the engine sends a catch-up diff (or a snapshot if the gap is
		// too large for the change log).
		if (closed || socket === undefined) {
			return;
		}
		socket.close();
	};

	const reconnect = () => {
		if (closed) return;
		if (reconnectTimer !== undefined) {
			clearTimeout(reconnectTimer);
			reconnectTimer = undefined;
		}
		const current = socket;
		if (current && current.readyState !== current.CLOSED) {
			immediateReconnect = true;
			current.close();
			return;
		}
		socket = undefined;
		connect();
	};

	session?.signal.addEventListener('abort', close, { once: true });
	const client: SyncClient = {
		close,
		collection,
		discardDeadLetter,
		disconnect,
		flush,
		listDeadLetters,
		rebaseDeadLetter,
		reconnect,
		retryDeadLetter,
		status: snapshotStatus,
		subscribeStatus
	};
	removeRuntimeClient = runtime?.registerClient?.(client) ?? undefined;
	removeInspectionClient = registerSyncRuntimeClient(client);

	return client;
};

export type { SyncCollectionState, SyncCollectionStatus };
export type {
	SyncClientConnectionStatus,
	SyncClientStatus,
	SyncFlushOptions,
	SyncFlushResult
} from './runtimeTransport';
