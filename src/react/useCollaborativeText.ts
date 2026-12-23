import { useCallback, useEffect, useRef, useState } from 'react';
import { createCollaborativeText } from '../client/collaborativeText';
import type {
	CollaborativeText,
	CollaborativeTextOptions,
	CollaborativeTextState
} from '../client/collaborativeText';
import type { TextState } from '../crdt';

/**
 * React binding for a CRDT collaborative-text field. Subscribes to the row's
 * field, merges remote edits into a local replica, and returns the merged
 * `text`, a `setText` that broadcasts the merge, and the connection `status`.
 * Concurrent edits from other clients converge with no clobbering and no custom
 * server mutation (the engine's `registerDocument` auto-registers the merge).
 *
 * SSR-safe: the socket opens in an effect, and re-opens if the target row/field
 * changes; it closes on unmount.
 */
export const useCollaborativeText = <State = TextState>(
	options: CollaborativeTextOptions<State>
) => {
	const [state, setState] = useState<CollaborativeTextState>({
		ready: false,
		refused: null,
		unsent: 0,
		status: 'connecting',
		text: ''
	});
	const controllerRef = useRef<CollaborativeText | null>(null);

	const bound = useRef(options.session);
	useEffect(() => {
		let stopped = false;
		let unsubscribe: (() => void) | undefined;
		// Strict Mode can immediately dispose the first mount. Consume a child
		// session only once that mount survives its synchronous cleanup.
		queueMicrotask(() => {
			if (stopped) return;
			try {
				const controller = createCollaborativeText<State>(options);
				controllerRef.current = controller;
				bound.current = options.session;
				unsubscribe = controller.subscribe(setState);
			} catch {
				setState({
					ready: false,
					status: 'closed',
					refused: 'Document unavailable',
					text: '',
					unsent: 0
				});
			}
		});
		return () => {
			stopped = true;
			unsubscribe?.();
			controllerRef.current?.close();
			controllerRef.current = null;
			bound.current = undefined;
		};
		// Re-open only when the subscription identity changes.
		// eslint-disable-next-line react-hooks/exhaustive-deps
	}, [
		options.url,
		options.collection,
		options.id,
		options.field,
		options.params,
		options.session,
		options.create,
		options.keyField,
		options.mutation,
		options.replica,
		options.synthetic
	]);

	const present =
		options.session === bound.current &&
		(!options.session || options.session.valid());
	const setText = useCallback(
		(next: string) => {
			if (present) controllerRef.current?.setText(next);
		},
		[present]
	);
	const anchorAt = useCallback(
		(index: number) => controllerRef.current?.anchorAt(index) ?? null,
		[]
	);
	const indexOfAnchor = useCallback(
		(anchor: string | null) =>
			controllerRef.current?.indexOfAnchor(anchor) ?? 0,
		[]
	);

	return {
		anchorAt,
		unsent: state.unsent,
		refused: state.refused,
		indexOfAnchor,
		ready: present && state.ready,
		setText,
		status: state.status,
		text: present ? state.text : ''
	};
};
