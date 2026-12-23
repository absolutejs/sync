import type {
	LocalMutationRecord,
	SyncLocalStore,
	SyncLocalTransaction
} from './localStore';

export type SyncIdentity = Readonly<{
	tenant: string;
	actor: string;
	account: string;
	permissionRevision: string;
	sessionId: string;
}>;
export const syncSessionKey = (identity: SyncIdentity) => {
	const parts = [
		identity.tenant,
		identity.actor,
		identity.account,
		identity.permissionRevision,
		identity.sessionId
	];
	if (parts.some((v) => typeof v !== 'string' || !v.trim() || v.length > 160))
		throw Error('Invalid Sync identity');
	return JSON.stringify(parts);
};
// Private to the client entry point. Only an explicit host verdict can pause IO.
export class SyncPolicyUnavailable extends Error {}
export type SyncSessionOptions = {
	namespace: string;
	store: SyncLocalStore;
	identity: SyncIdentity;
	readUntil: number;
	/** Return 'unavailable' only for a temporary policy outage. This never
	 * authorizes an operation. A verified foreground read lease may survive. */
	verify: (
		identity: SyncIdentity,
		action: 'read' | 'connect' | 'enqueue' | 'dispatch' | 'commit',
		readUntil: number,
		operation?: Readonly<
			Pick<LocalMutationRecord, 'operationId' | 'name' | 'args'>
		>
	) => boolean | 'unavailable' | Promise<boolean | 'unavailable'>;
	signal: AbortSignal;
	retry?: 'review' | 'durable-receipts';
	synthetic?: true;
	createId?: () => string;
};
export type SyncSession = Readonly<{
	store: SyncLocalStore;
	namespace: string;
	key: string;
	identity: SyncIdentity;
	signal: AbortSignal;
	valid: () => boolean;
	retry: boolean;
	check: (
		action: Parameters<SyncSessionOptions['verify']>[1],
		record?: LocalMutationRecord
	) => Promise<void>;
	logout: () => Promise<void>;
	close: () => void;
	id: () => string;
}>;
// Wake all local listeners synchronously. Other runtimes also check the durable
// marker in every transaction and must receive the host revocation signal.
const sessions = new Map<string, Set<() => void>>();
const marker = (key: string) => 'sync47:' + key;
const stopped = 'sync47-closed:';
const denied = () => new Error('Sync session unavailable');
const ensureProtected = (tx: SyncLocalTransaction, synthetic?: true) => {
	if (synthetic !== true && tx.protectedPersistence !== true)
		throw Error('Protected durable storage required');
};
export async function quarantineSyncNamespace({
	store,
	namespace,
	synthetic,
	expected,
	review
}: {
	store: SyncLocalStore;
	namespace: string;
	synthetic?: true;
	expected?: string;
	review?: {
		stopped: boolean;
		reason: string;
		evidence: string;
		operator: string;
	};
}) {
	if (
		!expected &&
		(!review ||
			review.stopped !== true ||
			![review.operator, review.reason, review.evidence].every(
				(x) => typeof x === 'string' && x.trim()
			))
	)
		throw Error('Offline review required');
	return store.transaction(namespace, 'readwrite', async (tx) => {
		ensureProtected(tx, synthetic);
		const prior = await tx.getInstallationId();
		if (prior?.startsWith(stopped)) return;
		if (expected && prior !== marker(expected)) throw denied();
		for (const { key } of await tx.listCollections())
			await tx.deleteCollection(key);
		for (const record of await tx.listMutations()) {
			const held: LocalMutationRecord = {
				...record,
				state: 'dead-letter',
				held: true,
				optimistic: [],
				inverse: [],
				deadLetteredAt: Date.now(),
				...(review ? { cutover: review } : {})
			};
			await tx.putMutation(held);
			if (!(await tx.getMutation(record.operationId))?.held)
				throw denied();
		}
		await tx.setInstallationId(
			stopped +
				(expected ??
					(namespace.startsWith(docPrefix) &&
					prior?.startsWith('sync47:')
						? prior.slice(7)
						: 'legacy'))
		);
	});
}
const docPrefix = 'sync49-document:';
const documents = new WeakMap<
	SyncSession,
	{ collection: string; id: string; used: boolean }
>();
const parents = new WeakMap<SyncSession, SyncSessionOptions>();
export const consumeDocumentSession = (
	session: SyncSession,
	collection: string,
	id: string
) => {
	const entry = documents.get(session);
	if (
		!entry ||
		entry.used ||
		entry.collection !== collection ||
		entry.id !== id
	)
		throw Error('Fresh document session required');
	entry.used = true;
};
export async function openDocumentSession(
	parent: SyncSession,
	collection: string,
	id: string,
	editorId: string
) {
	const config = parents.get(parent);
	if (
		!config ||
		documents.has(parent) ||
		![collection, id, editorId].every(
			(x) => typeof x === 'string' && x.trim() && x.length <= 200
		)
	)
		throw denied();
	const namespace =
		docPrefix +
		JSON.stringify([parent.namespace, collection, id, editorId]);
	const request = {
		name: collection + ':read',
		args: { id },
		operationId: editorId,
		attempts: 0,
		createdAt: Date.now(),
		optimistic: [],
		inverse: []
	};
	await parent.check('read', request);
	const child = await openSyncSession(
		{ ...config, namespace, signal: parent.signal },
		internal
	);
	documents.set(child, { collection, id, used: false });
	child.signal.addEventListener(
		'abort',
		() => {
			void child.logout().catch(() => {});
		},
		{ once: true }
	);
	return child;
}
const internal = Symbol('document');
export async function reviewSyncOperation(options: {
	freshSession?: SyncSession;
	store: SyncLocalStore;
	namespace: string;
	operationId: string;
	operator: string;
	reason: string;
	evidence: string;
	outcome: 'confirmed' | 'no-effect';
	synthetic?: true;
	verify: (
		record: LocalMutationRecord,
		decision: NonNullable<LocalMutationRecord['review']>
	) => Promise<boolean>;
}) {
	const {
		store,
		namespace,
		operationId,
		operator,
		reason,
		evidence,
		outcome,
		synthetic,
		verify
	} = options;
	if (
		!['confirmed', 'no-effect'].includes(outcome) ||
		![operator, reason, evidence].every(
			(x) => typeof x === 'string' && x.trim()
		)
	)
		throw denied();
	const decision = Object.freeze({
		operator,
		reason,
		evidence,
		outcome,
		at: Date.now()
	});
	const load = async (tx: SyncLocalTransaction) => {
		ensureProtected(tx, synthetic);
		const row = await tx.getMutation(operationId);
		if (!row?.held || row.review || row.operationId !== operationId)
			throw denied();
		return row;
	};
	const checkDocument = async () => {
		if (!namespace.startsWith(docPrefix)) return;
		const session = options.freshSession;
		if (!session || !parents.has(session) || documents.has(session))
			throw denied();
		const [, collection, id] = JSON.parse(
			namespace.slice(docPrefix.length)
		);
		const saved = await store.transaction(namespace, 'readonly', (tx) =>
			tx.getInstallationId()
		);
		if (!saved?.startsWith(stopped)) throw denied();
		const [tenant, actor, account, , sessionId] = JSON.parse(
			saved.slice(stopped.length)
		);
		const current = session.identity;
		if (
			tenant !== current.tenant ||
			actor !== current.actor ||
			account !== current.account ||
			sessionId === current.sessionId
		)
			throw denied();
		await session.check('read', {
			operationId,
			name: collection + ':review',
			args: { id },
			attempts: 0,
			createdAt: Date.now(),
			optimistic: [],
			inverse: []
		});
	};
	await checkDocument();
	const prior = await store.transaction(namespace, 'readonly', load);
	const fingerprint = JSON.stringify(prior);
	if ((await verify(structuredClone(prior), decision)) !== true)
		throw denied();
	await checkDocument();
	await store.transaction(namespace, 'readwrite', async (tx) => {
		const current = await load(tx);
		if (JSON.stringify(current) !== fingerprint) throw denied();
		await tx.putMutation({ ...current, review: decision });
	});
	return decision;
}
export const draftKey = Symbol('edit');
const writers = new WeakMap<
	SyncSession,
	(name: string, args: unknown) => Promise<string>
>();
export async function stageEdit(
	session: SyncSession,
	name: string,
	args: unknown
) {
	const write = writers.get(session);
	if (!write) throw denied();
	return write(name, args);
}
export async function openSyncSession(
	options: SyncSessionOptions,
	mode?: typeof internal
): Promise<SyncSession> {
	const {
		namespace,
		store: raw,
		readUntil,
		verify,
		signal,
		synthetic,
		createId
	} = options;
	const identity = Object.freeze({ ...options.identity });
	const key = syncSessionKey(identity),
		active = marker(key),
		start = Date.now();
	if (
		!namespace.trim() ||
		active.length > 490 ||
		!signal ||
		!Number.isSafeInteger(readUntil) ||
		readUntil <= start ||
		readUntil - start > 86400000
	)
		throw denied();
	const retry = options.retry === 'durable-receipts';
	const id = () => {
		const v = createId ? createId() : globalThis.crypto.randomUUID();
		if (typeof v !== 'string' || !v.trim()) throw denied();
		return v;
	};
	const controller = new AbortController();
	const valid = () =>
		!controller.signal.aborted &&
		!signal.aborted &&
		Date.now() >= start &&
		Date.now() < readUntil;
	const assert = () => {
		if (!valid()) throw denied();
	};
	const check = async (
		action: Parameters<typeof verify>[1],
		row?: LocalMutationRecord
	) => {
		assert();
		const verdict = await verify(
			identity,
			action,
			readUntil,
			row
				? structuredClone({
						operationId: row.operationId,
						name: row.name,
						args: row.args
					})
				: undefined
		);
		assert();
		if (verdict === 'unavailable')
			throw new SyncPolicyUnavailable('Sync policy unavailable');
		if (verdict !== true) throw denied();
	};
	await check('read');
	await raw.transaction(namespace, 'readwrite', async (tx) => {
		ensureProtected(tx, synthetic);
		const saved = await tx.getInstallationId();
		if (
			namespace.startsWith(docPrefix) &&
			(mode !== internal || saved !== undefined)
		)
			throw denied();
		if (saved === undefined) {
			if (
				(await tx.listCollections()).length ||
				(await tx.listMutations()).length
			)
				throw Error('Legacy Sync records require offline review');
			await tx.setInstallationId(active);
		} else if (saved !== active) throw denied();
		assert();
	});
	const store: SyncLocalStore = {
		transaction: async (ns, mode, run) => {
			assert();
			if (ns !== namespace) throw denied();
			const result = await raw.transaction(ns, mode, async (tx) => {
				ensureProtected(tx, synthetic);
				if ((await tx.getInstallationId()) !== active) throw denied();
				assert();
				const value = await run({
					...tx,
					getInstallationId: async () => identity.sessionId,
					setInstallationId: async () => {
						throw denied();
					}
				});
				assert();
				return value;
			});
			assert();
			return result;
		},
		deleteNamespace: async () => {
			throw Error('Use session.logout()');
		}
	};
	const groupKey = JSON.stringify([namespace, key]);
	const listeners = sessions.get(groupKey) ?? new Set<() => void>();
	const close = () => {
		listeners.delete(close);
		if (!listeners.size) sessions.delete(groupKey);

		controller.abort();
		clearTimeout(timer);
		signal.removeEventListener('abort', close);
	};
	listeners.add(close);
	sessions.set(groupKey, listeners);
	const timer = setTimeout(close, Math.max(0, readUntil - Date.now()));
	timer.unref?.();
	signal.addEventListener('abort', close, { once: true });
	if (!valid()) {
		close();
		throw denied();
	}
	const session = Object.freeze({
		namespace,
		identity,
		key,
		store,
		signal: controller.signal,
		valid,
		retry,
		id,
		check,
		close,
		logout: async () => {
			for (const stop of [...(sessions.get(groupKey) ?? [])]) stop();
			await quarantineSyncNamespace({
				store: raw,
				namespace,
				expected: key,
				synthetic
			});
		}
	});
	parents.set(session, {
		namespace,
		identity,
		readUntil,
		verify,
		store: raw,
		signal,
		synthetic,
		createId,
		retry: options.retry
	});
	writers.set(session, async (name, args) => {
		assert();
		const operationId = 'edit:' + globalThis.crypto.randomUUID();
		await raw.transaction(namespace, 'readwrite', async (tx) => {
			ensureProtected(tx, synthetic);
			const prior = await tx.getInstallationId();
			if (prior !== active && prior !== stopped + key) throw denied();
			if (await tx.getMutation(operationId)) throw denied();
			await tx.putMutation({
				name,
				args,
				operationId,
				createdAt: Date.now(),
				attempts: 0,
				held: true,
				state: 'dead-letter',
				deadLetteredAt: Date.now(),
				optimistic: [],
				inverse: []
			});
			if (!(await tx.getMutation(operationId))?.held) throw denied();
		});
		return operationId;
	});
	return session;
}
export type SessionWiring = {
	namespace: string;
	store: SyncLocalStore;
	session?: SyncSession;
	synthetic?: true;
};
export const requireSession = (options: SessionWiring) => {
	const s = options.session;
	if (!s && options.synthetic === true) return;
	if (
		!s ||
		!s.valid() ||
		s.namespace !== options.namespace ||
		s.store !== options.store
	)
		throw denied();
	return s;
};
export const claimSyncOperation = async (
	tx: SyncLocalTransaction,
	s: SyncSession,
	row: LocalMutationRecord
): Promise<LocalMutationRecord | undefined> => {
	const current = await tx.getMutation(row.operationId);
	if (
		!current ||
		current.held ||
		current.state === 'dead-letter' ||
		current.name !== row.name ||
		JSON.stringify(current.args) !== JSON.stringify(row.args) ||
		current.owner !== row.owner ||
		current.operationId !== row.operationId
	)
		return;
	const now = Date.now();
	if (
		current.claim &&
		(!s.retry || !current.claim.retry || current.claim.until > now)
	)
		return;
	const request = JSON.stringify([
		s.key,
		current.operationId,
		current.name,
		current.args,
		current.owner
	]);
	if (current.claim && current.claim.request !== request) {
		await holdSyncOperation(tx, current);
		return;
	}
	const next = {
		...current,
		attempts: current.attempts + 1,
		claim: { request, id: s.id(), until: now + 60000, retry: s.retry },
		nextAttemptAt: undefined
	};
	await tx.putMutation(next);
	return next;
};
export const holdSyncOperation = async (
	tx: SyncLocalTransaction,
	row: LocalMutationRecord
) => {
	const current = await tx.getMutation(row.operationId);
	if (
		!current ||
		!row.claim ||
		current.claim?.id !== row.claim.id ||
		current.held
	)
		return;
	await tx.putMutation({
		...current,
		held: true,
		state: 'dead-letter',
		deadLetteredAt: Date.now()
	});
};
