import type { Change } from '@absolutejs/changelog';

export const change: Change = {
	detail: 'An edit made before the document\'s first snapshot was held as text and replayed as "replace the document with this" once the snapshot arrived, so it deleted every character the replica had never seen. An editor that reported the empty text while loading emptied a whole file on open. Such an edit is now a change from the empty text the replica knew: it is applied to the local replica, merged with the snapshot (text typed early is inserted) and sent then, and setting the empty text before hydration changes nothing. Edits after hydration behave as before.',
	kind: 'fixed',
	summary:
		'Collaborative text no longer erases a document with an edit made before it loaded',
	symbols: ['createCollaborativeText', 'CollaborativeTextState']
};
