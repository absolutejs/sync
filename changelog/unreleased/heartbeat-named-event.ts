import type { Change } from '@absolutejs/changelog';

export const change: Change = {
	detail: 'The stream kept itself alive with `: ping` comment lines, which a browser never shows to the page, so a quiet but healthy subscription looked dead to anything watching the EventSource (a page monitor reported every idle stream as stalled after a minute). The keep-alive is now a named event, `SYNC_HEARTBEAT_EVENT`, with the time as its data, and both subscribers listen for it. A named event never reaches `onmessage`, so older clients and custom readers are unaffected.',
	kind: 'fixed',
	summary: 'An idle sync stream no longer looks stalled: the keep-alive is an event the page can see',
	symbols: ['sync', 'createSyncSubscriber', 'createSharedSyncSubscriber', 'SYNC_HEARTBEAT_EVENT']
};
