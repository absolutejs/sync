import type { TextCrdtAdapter } from '../crdt';
import type { SyncEngine } from './syncEngine';
import type { MutationActions } from './mutation';

export type DocumentKey = { tenant: string; collection: string; id: string };
export type DocumentRecord = {
	generation: string;
	revision: number;
	body: unknown;
	deleted: boolean;
	review?: DocumentReview;
};
export type DocumentReview = {
	operator: string;
	reason: string;
	evidence: string;
};
export type DocumentStore = {
	read: (key: DocumentKey) => Promise<DocumentRecord | undefined>;
	/** Serialize even missing keys until the caller's receipt transaction commits. */
	lock: (
		tx: unknown,
		key: DocumentKey
	) => Promise<DocumentRecord | undefined>;
	save: (
		tx: unknown,
		key: DocumentKey,
		prior: number,
		row: DocumentRecord
	) => Promise<void>;
};
type Edit = { id: string; generation: string; body: unknown };
type Command =
	| Edit
	| {
			id: string;
			text: string;
			review?: DocumentReview;
			generation?: string;
			revision?: number;
	  }
	| { id: string; generation: string; revision: number };
type Action = 'create' | 'merge' | 'delete' | 'rebase' | 'adopt';
export type DocumentOptions<S> = {
	collection: string;
	adapter: TextCrdtAdapter<S>;
	store: DocumentStore;
	tenant: (ctx: unknown) => string;
	authorize: (
		ctx: unknown,
		key: DocumentKey,
		action: Action | 'read',
		request: unknown,
		tx?: unknown
	) => Promise<boolean>;
	/** Independently check the visible text and reviewer against trusted evidence. */
	verifyText: (
		tx: unknown,
		key: DocumentKey,
		text: string,
		review: DocumentReview,
		prior: DocumentRecord | undefined
	) => Promise<boolean>;
};
export function defineDocument<S>(options: DocumentOptions<S>) {
	if (
		!options?.store ||
		![
			options.tenant,
			options.authorize,
			options.verifyText,
			options.store.read,
			options.store.lock,
			options.store.save,
			options.adapter?.create,
			options.adapter?.merge,
			options.adapter?.textOf
		].every((fn) => typeof fn === 'function')
	)
		throw Error('Incomplete managed document configuration');
	return Object.freeze({ ...options });
}
const token = (value: unknown) => {
	if (typeof value !== 'string' || !value.trim() || value.length > 200)
		throw Error('Invalid document identifier');
	return value;
};
export const documentTransactions = new WeakMap<MutationActions, unknown>();
export function installDocument<S>(
	engine: SyncEngine,
	options: DocumentOptions<S>
) {
	const { collection, adapter, store, authorize, tenant, verifyText } =
		defineDocument(options);
	token(collection);
	const keyFor = (ctx: unknown, id: unknown) =>
		Object.freeze({
			tenant: token(tenant(ctx)),
			collection,
			id: token(id)
		});
	const allowed = async (
		ctx: unknown,
		key: DocumentKey,
		action: Action | 'read',
		request: unknown,
		tx?: unknown
	) => {
		if (
			(await authorize(
				ctx,
				key,
				action,
				structuredClone(request),
				tx
			)) !== true ||
			tenant(ctx) !== key.tenant
		)
			throw Error('Document access denied');
	};
	engine.register({
		name: collection,
		authorize: async (p: { id: string }, ctx: unknown) => {
			await allowed(ctx, keyFor(ctx, p.id), 'read', p);
			return true;
		},
		hydrate: async (p: { id: string }, ctx: unknown) => {
			const key = keyFor(ctx, p.id);
			await allowed(ctx, key, 'read', p);
			const row = await store.read(key);
			await allowed(ctx, key, 'read', p);
			return !row || row.deleted
				? []
				: [
						{
							id: key.id,
							body: row.body,
							generation: row.generation,
							revision: row.revision
						}
					];
		}
	});
	for (const action of [
		'create',
		'merge',
		'delete',
		'rebase',
		'adopt'
	] as const) {
		engine.registerMutation({
			name: collection + ':' + action,
			authorize: async (args: Command, ctx: unknown) => {
				await allowed(ctx, keyFor(ctx, args.id), action, args);
				return true;
			},
			handler: async (
				args: Command,
				ctx: unknown,
				actions: MutationActions
			) => {
				const tx = documentTransactions.get(actions);
				if (tx == null)
					throw Error('Managed document transaction required');
				const input = structuredClone(args);
				const key = keyFor(ctx, input.id);
				const prior = await store.lock(tx, key);
				await allowed(ctx, key, action, input, tx);
				const first = action === 'create' || action === 'adopt';
				if (
					first
						? prior !== undefined
						: !prior ||
							prior.deleted ||
							!('generation' in input) ||
							prior.generation !== input.generation
				)
					throw Error('Document generation unavailable');
				if (
					!first &&
					action !== 'merge' &&
					(!('revision' in input) ||
						input.revision !== prior!.revision)
				)
					throw Error('Document revision changed');
				let body: unknown = null;
				let review: DocumentReview | undefined;
				if (action === 'merge') {
					if (
						!('body' in input) ||
						Object.keys(input).length !== 3 ||
						input.body == null
					)
						throw Error('Expected exact document edit');
					body = adapter.merge(prior!.body as S, input.body as S);
				} else if (action !== 'delete') {
					if (!('text' in input) || typeof input.text !== 'string')
						throw Error('Expected visible text');
					if (action !== 'create') {
						const proof = input.review;
						if (!proof) throw Error('Document review required');
						review = {
							operator: token(proof.operator),
							reason: token(proof.reason),
							evidence: token(proof.evidence)
						};
						if (
							action === 'rebase' &&
							adapter.textOf(prior!.body as S) !== input.text
						)
							throw Error('Visible text changed');
						if (
							(await verifyText(
								tx,
								key,
								input.text,
								{ ...review },
								structuredClone(prior)
							)) !== true
						)
							throw Error('Unverified text');
					}
					const doc = adapter.create(crypto.randomUUID());
					doc.setText(input.text);
					body = doc.state();
					if (adapter.textOf(body as S) !== input.text)
						throw Error('Text import failed');
				}
				const generation =
					action === 'merge' || action === 'delete'
						? prior!.generation
						: crypto.randomUUID();
				const revision = (prior?.revision ?? 0) + 1;
				if (!Number.isSafeInteger(revision))
					throw Error('Document revision exhausted');
				await allowed(ctx, key, action, input, tx);
				await store.save(tx, key, revision - 1, {
					generation,
					revision,
					deleted: action === 'delete',
					body,
					...(review ? { review } : {})
				});
				await allowed(ctx, key, action, input, tx);
				await actions.change(collection, {
					op: 'update',
					row: { id: key.id }
				});
				return { id: key.id, generation, revision };
			}
		});
	}
}
