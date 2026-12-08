import {
	listenForHeartbeat,
	type ReactiveEvent,
	SYNC_OPEN_TOPIC
} from '../reactiveHub';
import { createSharedSyncSubscriber } from './sharedSubscriber';

export type SyncSubscriberOptions = {
	/** Topics to subscribe to. A trailing `*` matches by prefix server-side. */
	topics: string[];
	/**
	 * Called for every reactive event pushed from the server, including the
	 * open frame the server sends when a connection (re)opens, whose topic
	 * is {@link SYNC_OPEN_TOPIC}. That frame says the stream is live, not
	 * that anything changed: check {@link isSyncOpenEvent} before treating
	 * an event as a change (a reconnect is the time to catch up).
	 */
	onEvent: (event: ReactiveEvent) => void;
	/** SSE endpoint mounted by the {@link sync} plugin. Defaults to `/sync`. */
	url?: string;
	onOpen?: () => void;
	onError?: (event: Event) => void;
	/** Send cookies with the SSE request (cross-origin auth). */
	withCredentials?: boolean;
	/**
	 * EventSource implementation to use. Defaults to the global one; pass a polyfill
	 * for non-browser runtimes.
	 */
	eventSourceImpl?: typeof EventSource;
	/**
	 * Share one EventSource per endpoint with every other shared subscriber on
	 * the page (see {@link createSharedSyncSubscriber}). Defaults to `false`:
	 * a private connection per subscriber.
	 */
	shared?: boolean;
};

/**
 * Whether an event is the server's open frame (a connection opened or
 * reopened) rather than a publish on a subscribed topic. Refetching on it
 * refetches every subscriber's data once per page load for nothing.
 */
export const isSyncOpenEvent = (event: ReactiveEvent) =>
	event.topic === SYNC_OPEN_TOPIC;

export type SyncSubscriber = {
	close: () => void;
	/** The underlying EventSource, for advanced listeners. */
	source: EventSource;
};

/**
 * Subscribe a browser to the server's {@link ReactiveHub} over SSE. `onEvent` fires
 * whenever a subscribed topic is published — the cue to refetch (or read the pushed
 * payload) instead of polling. EventSource reconnects automatically on transient
 * network drops.
 */
export const createSyncSubscriber = (
	options: SyncSubscriberOptions
): SyncSubscriber => {
	if (options.shared) {
		return createSharedSyncSubscriber(options);
	}
	const {
		topics,
		onEvent,
		url = '/sync',
		onOpen,
		onError,
		withCredentials,
		eventSourceImpl
	} = options;
	const Impl = eventSourceImpl ?? globalThis.EventSource;
	if (!Impl) {
		throw new Error(
			'createSyncSubscriber requires EventSource. Run in a browser or pass eventSourceImpl.'
		);
	}

	const params = new URLSearchParams({ topics: topics.join(',') });
	const separator = url.includes('?') ? '&' : '?';
	const source = new Impl(`${url}${separator}${params.toString()}`, {
		withCredentials: withCredentials ?? false
	});

	listenForHeartbeat(source);
	source.onmessage = (event) => {
		try {
			onEvent(JSON.parse(event.data) as ReactiveEvent);
		} catch {
			// ignore non-JSON frames
		}
	};
	if (onOpen) {
		source.onopen = () => onOpen();
	}
	if (onError) {
		source.onerror = (event) => onError(event);
	}

	return {
		close: () => source.close(),
		source
	};
};
