import { recordSyncFailure, recordSyncSuccess } from './healthLog';

export type WriteBehindCacheOptions<K, V> = {
	/** Names this cache in Sync's health log (`sync_pack_stores`), as
	 *  `write-behind:<name>.persist`. Default `cache`. */
	name?: string;
	/** Longest wait between retries of a failed persist. Default 30 s. */
	maxRetryMs?: number;
	/**
	 * Read a value from the durable store on a cache miss. Called at most once per
	 * key until the entry is evicted.
	 */
	load: (key: K) => Promise<V | undefined> | V | undefined;
	/** Persist a value to the durable store. Runs in the background (write-behind). */
	persist: (key: K, value: V) => Promise<void> | void;
	/** Remove a value from the durable store. */
	remove?: (key: K) => Promise<void> | void;
	/**
	 * Coalesce writes: each key persists at most once per window. A burst of
	 * `set`s collapses into a single durable write. Defaults to 250ms.
	 */
	debounceMs?: number;
	/**
	 * After a key persists, return true to drop it from the in-memory cache so the
	 * cache stays bounded to "hot" entries (e.g. evict terminal sessions). The next
	 * `get` reloads it via `load`. Defaults to never evicting.
	 */
	evict?: (value: V, key: K) => boolean;
	/**
	 * Called when a background persist throws. The cache stays authoritative and the
	 * key is retried with backoff (and re-persists on its next `set`), so a durable
	 * store blip doesn't drop live state. Every failure is also recorded in Sync's
	 * health log. Defaults to a no-op.
	 */
	onPersistError?: (error: unknown, key: K) => void;
};

export type WriteBehindCache<K, V> = {
	/** Cached value, or load-through from the durable store on a miss. */
	get: (key: K) => Promise<V | undefined>;
	/** Cached value only — synchronous, never touches the durable store. */
	peek: (key: K) => V | undefined;
	has: (key: K) => boolean;
	/** Write to memory immediately and schedule a coalesced durable persist. */
	set: (key: K, value: V) => void;
	/** Drop from cache and the durable store. */
	delete: (key: K) => Promise<void>;
	keys: () => IterableIterator<K>;
	values: () => IterableIterator<V>;
	size: () => number;
	/** Persist every pending key to the durable store now. Call on shutdown. */
	flush: () => Promise<void>;
};

/**
 * Wrap a durable store (Postgres, SQLite, Drizzle, Prisma, file, S3, an HTTP API …)
 * with an in-memory hot cache and write-behind persistence.
 *
 * Reads are served from memory; writes hit memory synchronously and are flushed to
 * the durable store in coalesced background batches. The durable store stays the
 * source of truth for history and cross-instance reads, while a latency-sensitive
 * hot path (a per-frame voice session, presence, cursors, game state) stays fast.
 *
 * This is the "fast authoritative local state, durable persistence synced behind it"
 * split a sync engine like Convex makes — without adopting a whole sync-engine
 * backend. Bring your own store via `load`/`persist`/`remove`.
 */
export const createWriteBehindCache = <K, V>(
	options: WriteBehindCacheOptions<K, V>
): WriteBehindCache<K, V> => {
	const debounceMs = options.debounceMs ?? 250;
	const cache = new Map<K, V>();
	const timers = new Map<K, ReturnType<typeof setTimeout>>();
	const failures = new Map<K, number>();
	const maxRetryMs = options.maxRetryMs ?? 30_000;
	const healthKey = `write-behind:${options.name ?? 'cache'}`;

	const persist = async (key: K) => {
		timers.delete(key);
		const value = cache.get(key);
		if (value === undefined) {
			return;
		}
		try {
			await options.persist(key, value);
			failures.delete(key);
			recordSyncSuccess('store', `${healthKey}.persist`);
			if (options.evict?.(value, key)) {
				cache.delete(key);
			}
		} catch (error) {
			recordSyncFailure('store', `${healthKey}.persist`, error);
			// The value lives only in memory until a persist works: retry
			// rather than wait for the next `set`, which may never come.
			const attempt = (failures.get(key) ?? 0) + 1;
			failures.set(key, attempt);
			schedulePersist(
				key,
				Math.min(maxRetryMs, debounceMs * 2 ** attempt)
			);
			try {
				options.onPersistError?.(error, key);
			} catch {
				/* An observer can't stop the retry. */
			}
		}
	};

	const schedulePersist = (key: K, delayMs = debounceMs) => {
		if (timers.has(key)) {
			return;
		}
		const timer = setTimeout(() => {
			void persist(key);
		}, delayMs);
		// A retry must not keep a process alive that is shutting down.
		if (delayMs !== debounceMs) timer.unref?.();
		timers.set(key, timer);
	};

	return {
		get: async (key) => {
			const cached = cache.get(key);
			if (cached !== undefined) {
				return cached;
			}
			const loaded = await options.load(key);
			if (loaded !== undefined) {
				cache.set(key, loaded);
			}
			return loaded;
		},
		peek: (key) => cache.get(key),
		has: (key) => cache.has(key),
		set: (key, value) => {
			cache.set(key, value);
			schedulePersist(key);
		},
		delete: async (key) => {
			const timer = timers.get(key);
			if (timer) {
				clearTimeout(timer);
				timers.delete(key);
			}
			cache.delete(key);
			failures.delete(key);
			await options.remove?.(key);
		},
		keys: () => cache.keys(),
		values: () => cache.values(),
		size: () => cache.size,
		flush: async () => {
			for (const timer of timers.values()) {
				clearTimeout(timer);
			}
			timers.clear();
			await Promise.all([...cache.keys()].map((key) => persist(key)));
		}
	};
};
