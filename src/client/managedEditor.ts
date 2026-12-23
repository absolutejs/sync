import { createSyncClient } from './syncClient';
import { consumeDocumentSession, draftKey, stageEdit } from './session';
import type {
	CollaborativeText,
	CollaborativeTextOptions,
	CollaborativeTextState
} from './collaborativeText';
import { createTextCrdt, type CrdtText, type TextState } from '../crdt';

export function managedEditor<S>(
	options: CollaborativeTextOptions<S>
): CollaborativeText {
	const { session, id, collection, create, onStorageError } = options;
	if (
		!session?.valid() ||
		typeof id !== 'string' ||
		!id.trim() ||
		options.field !== 'body' ||
		options.replica !== undefined ||
		options.params !== undefined ||
		options.keyField !== undefined ||
		options.mutation !== undefined ||
		typeof onStorageError !== 'function'
	)
		throw Error(
			'Managed document requires a dedicated verified session, body field and storage error handler'
		);
	consumeDocumentSession(session, collection, id);
	const client = createSyncClient({
		url: options.url,
		webSocketImpl: options.webSocketImpl,
		socketTicket: options.socketTicket,
		durable: { session, namespace: session.namespace, store: session.store }
	});
	const handle = client.collection<{
		id: string;
		generation: string;
		revision: number;
		body: S;
	}>({ collection, params: { id } });
	let state: CollaborativeTextState = {
		ready: false,
		refused: null,
		text: '',
		unsent: 0,
		status: 'connecting'
	};
	let generation: string | undefined,
		revision = 0,
		replica: CrdtText<S> | undefined;
	const listeners = new Set<(value: CollaborativeTextState) => void>();
	const emit = () => {
		for (const fn of listeners) {
			try {
				fn({ ...state });
			} catch {}
		}
	};
	const failure = () => {
		try {
			onStorageError(Error('Protected edit storage requires review'));
		} catch {}
	};
	const stop = (refused: string | null = null) => {
		if (state.status === 'closed') return;
		state = {
			text: '',
			ready: false,
			refused,
			status: 'closed',
			unsent: 0
		};
		replica = undefined;
		emit();
		listeners.clear();
		client.close();
		void session.logout().catch(failure);
	};
	handle.subscribe((snapshot) => {
		if (state.status === 'closed') return;
		if (
			snapshot.status === 'closed' ||
			snapshot.error != null ||
			!session.valid()
		)
			return stop('Document unavailable');
		if (snapshot.status !== 'ready') {
			state = { ...state, status: snapshot.status, ready: false };
			emit();
			return;
		}
		const row = snapshot.data[0];
		if (
			!row ||
			snapshot.data.length !== 1 ||
			row.id !== id ||
			!row.generation ||
			typeof row.generation !== 'string' ||
			(generation !== undefined && row.generation !== generation) ||
			!Number.isSafeInteger(row.revision) ||
			row.revision < revision ||
			row.revision < 1
		)
			return stop('Document unavailable');
		try {
			if (!replica) {
				const uuid = crypto.randomUUID();
				replica = create
					? create(uuid, structuredClone(row.body))
					: (createTextCrdt(
							uuid,
							structuredClone(row.body) as unknown as TextState
						) as unknown as CrdtText<S>);
			} else replica.merge(row.body);
			generation = row.generation;
			revision = row.revision;
			state = {
				...state,
				text: replica.text(),
				status: 'ready',
				ready: true
			};
			emit();
		} catch {
			stop('Document requires review');
		}
	});
	const valid = () => {
		if (!session.valid()) stop();
		return state.ready && state.status === 'ready';
	};
	return {
		get: () => {
			valid();
			return { ...state };
		},
		subscribe(fn) {
			valid();
			if (state.status !== 'closed') listeners.add(fn);
			fn({ ...state });
			return () => listeners.delete(fn);
		},
		close: () => stop(),
		anchorAt: (index) =>
			valid() ? (replica?.anchorAt?.(index) ?? null) : null,
		indexOfAnchor: (anchor) =>
			valid() ? (replica?.indexOfAnchor?.(anchor) ?? 0) : 0,
		setText(next) {
			if (!valid() || !replica) throw Error('Document unavailable');
			if (next === state.text) return;
			replica.setText(next);
			const args = {
				id,
				generation,
				body: structuredClone(replica.state())
			};
			const name = collection + ':merge';
			const staged = stageEdit(session, name, args);
			state = {
				...state,
				text: replica.text(),
				unsent: state.unsent + 1
			};
			emit();
			void staged
				.then(
					async (draft) => {
						if (!valid()) return stop('Edit requires review');
						const request = { name, args, [draftKey]: draft };
						const receipt = await handle.mutate<{
							id: string;
							generation: string;
							revision: number;
						}>(request);
						if (state.status === 'closed') return;
						if (
							receipt?.id !== id ||
							receipt.generation !== generation ||
							!Number.isSafeInteger(receipt.revision)
						)
							return stop('Edit requires review');
						state = {
							...state,
							unsent: Math.max(0, state.unsent - 1)
						};
						emit();
					},
					() => {
						failure();
						stop('Edit persistence failed');
					}
				)
				.catch(() => stop('Edit requires review'));
		}
	};
}
