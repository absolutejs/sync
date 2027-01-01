import type { Change } from '@absolutejs/changelog';
import type * as Api from '../../src/index';

export const change: Change<typeof Api> = {
	kind: 'fixed',
	summary: 'Release live subscriptions when a reader cancels its stream',
	detail: 'Live pages and the developer dashboard now release listeners and timers even when the request remains open. Slow readers no longer accumulate periodic frames. The synthetic row feed respects reader demand, and the JSON serializer reuses its UTF-8 decoder between complete binary messages.'
};
