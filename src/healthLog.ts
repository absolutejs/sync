// What Sync saw while the app ran, for the checks in `@absolutejs/sync/health`:
// calls to each dependency the engine, its adapters and packs are given (the
// cluster bus, change sources, re-reads after a change, pack stores, outgoing
// sends such as digest emails, CRDT state), recorded so a readiness check can
// tell a working dependency from a broken one.
//
// The log is per process and lives on `globalThis` under a registered symbol,
// so every bundled entry point shares one log. Only dependency and method
// names and outcome kinds are kept: never a row, a payload or an error message.

export type SyncHealthSeries =
	| 'bus'
	| 'crdt'
	| 'refetch'
	| 'send'
	| 'source'
	| 'store';

export type SyncFailureKind =
	| 'busy'
	| 'conflict'
	| 'credentials'
	| 'down'
	| 'empty'
	| 'error'
	| 'expired'
	| 'full'
	| 'invalid'
	| 'leak'
	| 'permission'
	| 'readonly'
	| 'rejected'
	| 'schema'
	| 'timeout';

export type SyncHealthEvent = {
	at: number;
	key: string;
	kind: SyncFailureKind | 'success';
	ok: boolean;
};

export type SyncHealthCounts = { failed: number; ok: number };

type SyncHealthLog = {
	counts: Map<string, Map<number, SyncHealthCounts>>;
	lastSuccess: Map<string, number>;
	series: Map<SyncHealthSeries, SyncHealthEvent[]>;
};

const MINUTE = 60_000;
const RETENTION_MS = 60 * MINUTE;
const MAX_EVENTS = 500;
const MAX_KEYS = 1_000;
const SUCCESS_SPACING_MS = 1_000;
const STATE = Symbol.for('@absolutejs/sync/health-log');

const isLog = (value: unknown): value is SyncHealthLog =>
	value instanceof Object &&
	Reflect.get(value, 'series') instanceof Map &&
	Reflect.get(value, 'lastSuccess') instanceof Map;

const sharedLog = () => {
	const existing: unknown = Reflect.get(globalThis, STATE);
	if (isLog(existing)) return existing;
	const fresh: SyncHealthLog = {
		counts: new Map(),
		lastSuccess: new Map(),
		series: new Map()
	};
	Reflect.set(globalThis, STATE, fresh);
	return fresh;
};

const log = sharedLog();

const capped = <Key>(entries: {
	size: number;
	delete: (key: Key) => boolean;
	keys: () => Iterable<Key>;
}) => {
	for (const key of entries.keys()) {
		if (entries.size <= MAX_KEYS) return;
		entries.delete(key);
	}
};

const count = (
	name: string,
	added: Partial<SyncHealthCounts>,
	when: number
) => {
	let minutes = log.counts.get(name);
	if (!minutes) {
		minutes = new Map();
		log.counts.set(name, minutes);
		capped(log.counts);
	}
	const minute = Math.floor(when / MINUTE) * MINUTE;
	let counts = minutes.get(minute);
	if (!counts) {
		counts = { failed: 0, ok: 0 };
		minutes.set(minute, counts);
		for (const at of minutes.keys())
			if (at < when - RETENTION_MS) minutes.delete(at);
	}
	counts.failed += added.failed ?? 0;
	counts.ok += added.ok ?? 0;
};

const append = (series: SyncHealthSeries, event: SyncHealthEvent) => {
	const events = log.series.get(series) ?? [];
	events.push(event);
	if (events.length >= MAX_EVENTS * 2) events.splice(0, MAX_EVENTS);
	log.series.set(series, events);
};

/** Success events are spaced a second apart, but the first one after a failure
 *  is always kept: "in a row" must mean nothing worked in between. */
export const recordSyncSuccess = (
	series: SyncHealthSeries,
	key: string,
	when = Date.now()
) => {
	const name = `${series}:${key}`;
	count(name, { ok: 1 }, when);
	const last = log.lastSuccess.get(name);
	if (last !== undefined && when - last < SUCCESS_SPACING_MS) return;
	log.lastSuccess.set(name, when);
	capped(log.lastSuccess);
	append(series, { at: when, key, kind: 'success', ok: true });
};

export const recordSyncProblem = (
	series: SyncHealthSeries,
	key: string,
	kind: SyncFailureKind,
	when = Date.now()
) => {
	const name = `${series}:${key}`;
	count(name, { failed: 1 }, when);
	log.lastSuccess.delete(name);
	append(series, { at: when, key, kind, ok: false });
};

const read = (value: unknown, name: string): unknown =>
	value instanceof Object ? Reflect.get(value, name) : undefined;

const MAX_CAUSES = 5;
const causesOf = (error: unknown) => {
	const chain: unknown[] = [];
	for (
		let link = error;
		link instanceof Object &&
		chain.length < MAX_CAUSES &&
		!chain.includes(link);
		link = read(link, 'cause')
	)
		chain.push(link);
	return chain;
};

const statusOf = (error: unknown) => {
	for (const name of ['status', 'statusCode', 'httpStatus']) {
		const value = Number(read(error, name));
		if (Number.isInteger(value) && value >= 100 && value < 600)
			return value;
	}
	const nested = Number(read(read(error, 'response'), 'status'));
	return Number.isInteger(nested) ? nested : Number.NaN;
};

/* Postgres reports a five-character SQLSTATE: in `code` (node-postgres,
 * postgres.js) or `errno` (Bun's SQL). */
const sqlStateOf = (error: unknown) =>
	[read(error, 'code'), read(error, 'errno')].find(
		(value): value is string =>
			typeof value === 'string' && /^[0-9A-Z]{5}$/u.test(value)
	);

const SQL_STATES: ReadonlyArray<[RegExp, SyncFailureKind]> = [
	[/^42P01$|^42703$|^42883$/u, 'schema'],
	// Class 28: the database refused the login (wrong password, no such role).
	[/^28/u, 'credentials'],
	[/^42501$/u, 'permission'],
	[/^25006$/u, 'readonly'],
	[/^57014$/u, 'timeout'],
	[/^53100$/u, 'full'],
	[/^53/u, 'busy'],
	[/^08|^57P0[123]$/u, 'down'],
	[/^40001$|^40P01$/u, 'conflict']
];

const FAILURE_KINDS: ReadonlySet<string> = new Set<SyncFailureKind>([
	'busy',
	'conflict',
	'credentials',
	'down',
	'empty',
	'error',
	'expired',
	'full',
	'invalid',
	'leak',
	'permission',
	'readonly',
	'rejected',
	'schema',
	'timeout'
]);

export const isSyncFailureKind = (value: unknown): value is SyncFailureKind =>
	typeof value === 'string' && FAILURE_KINDS.has(value);

/** The property a package sets on an error (or its cause) to say what kind of
 *  failure it is, when only the package knows: a sealing key that can't
 *  decrypt is "credentials", a corrupt stored row is "invalid". */
export const SYNC_FAILURE = 'syncFailure';

export type SyncFailureHint = {
	syncFailure: SyncFailureKind;
};

/**
 * An error that says its kind, for a package to throw (or pass as `cause`)
 * when its message must stay generic. Only the name and the kind are read;
 * the message never reaches the log.
 */
export const syncFailure = (
	kind: SyncFailureKind,
	message = 'Sync dependency failed',
	options: { cause?: unknown; name?: string } = {}
): Error & SyncFailureHint => {
	const error = new Error(
		message,
		options.cause === undefined ? undefined : { cause: options.cause }
	);
	if (options.name) error.name = options.name;
	return Object.assign(error, { syncFailure: kind });
};

/* Redis answers with an uppercase error prefix (ioredis, node-redis and
 * Bun's client all keep it in the message). */
const REDIS_ERRORS: ReadonlyArray<[RegExp, SyncFailureKind]> = [
	[/\b(NOAUTH|WRONGPASS)\b/u, 'credentials'],
	[/\bNOPERM\b/u, 'permission'],
	[/\bREADONLY\b/u, 'readonly'],
	[/\bOOM\b/u, 'full'],
	[/\b(LOADING|BUSY|MASTERDOWN)\b/u, 'busy']
];

/* gRPC clients (Google Pub/Sub and others) report a numeric status `code`
 * beside a `details` string. */
const GRPC_CODES: ReadonlyMap<number, SyncFailureKind> = new Map([
	[4, 'timeout'],
	[5, 'schema'],
	[7, 'permission'],
	[8, 'busy'],
	[14, 'down'],
	[16, 'credentials']
]);

const kindOf = (error: unknown): SyncFailureKind => {
	const hinted = read(error, SYNC_FAILURE);
	if (isSyncFailureKind(hinted)) return hinted;
	const grpc = read(error, 'code');
	if (
		typeof grpc === 'number' &&
		typeof read(error, 'details') === 'string'
	) {
		const known = GRPC_CODES.get(grpc);
		if (known) return known;
	}
	const state = sqlStateOf(error);
	const known = state && SQL_STATES.find(([pattern]) => pattern.test(state));
	if (known) return known[1];
	// A source that found nothing to read: not broken, unless it keeps happening.
	if (read(error, 'code') === 'no_value') return 'empty';
	const text = [
		read(error, 'name'),
		read(error, 'code'),
		read(error, 'message')
	]
		.filter((part) => typeof part === 'string')
		.join(' ');
	const redis = REDIS_ERRORS.find(([pattern]) => pattern.test(text));
	if (redis) return redis[1];
	const status = statusOf(error);
	if (
		/TimeoutError|ETIMEDOUT|timed? ?out/iu.test(text) ||
		status === 408 ||
		status === 504
	)
		return 'timeout';
	if (
		(status >= 500 && status < 600) ||
		/ECONNREFUSED|ECONNRESET|ENOTFOUND|EAI_AGAIN|EPIPE|fetch failed|unable to connect|Connection terminated|connection closed/iu.test(
			text
		)
	)
		return 'down';
	if (
		status === 401 ||
		status === 403 ||
		/unauthori[sz]ed|forbidden|invalid api key|password authentication failed|AUTHENTICATIONFAILED/iu.test(
			text
		)
	)
		return 'credentials';
	if (status === 429) return 'busy';
	if (status >= 400 && status < 500) return 'rejected';
	return 'error';
};

/** The first cause that says more than "it failed". */
export const syncFailureKind = (error: unknown): SyncFailureKind =>
	causesOf(error)
		.map(kindOf)
		.find((kind) => kind !== 'error') ?? 'error';

export const recordSyncFailure = (
	series: SyncHealthSeries,
	key: string,
	error: unknown
) => recordSyncProblem(series, key, syncFailureKind(error));

export const syncCounts = (
	series: SyncHealthSeries,
	key: string,
	since: number
) => {
	const total: SyncHealthCounts = { failed: 0, ok: 0 };
	for (const [minute, counts] of log.counts.get(`${series}:${key}`) ?? []) {
		if (minute + MINUTE <= since) continue;
		total.failed += counts.failed;
		total.ok += counts.ok;
	}
	return total;
};

export const syncHealthEvents = (series: SyncHealthSeries) => {
	const oldest = Date.now() - RETENTION_MS;
	return (log.series.get(series) ?? []).filter((event) => event.at >= oldest);
};

/** Forget everything recorded, for tests. */
export const clearSyncHealthLog = () => {
	log.counts.clear();
	log.lastSuccess.clear();
	log.series.clear();
};

const isThenable = (value: unknown): value is PromiseLike<unknown> =>
	value instanceof Object && typeof Reflect.get(value, 'then') === 'function';

/* Kinds that say the dependency itself is unreachable, refusing the app or
 * out of capacity, as opposed to answering "no". */
const INFRASTRUCTURE: ReadonlySet<SyncFailureKind> = new Set([
	'busy',
	'credentials',
	'down',
	'full',
	'permission',
	'readonly',
	'schema',
	'timeout'
]);

export type SyncWatchOptions = {
	/** Prefix for each method's key, such as "mandate-store.". */
	prefix?: string;
	/** Errors that are decisions or someone else's fault, not this
	 *  dependency's: neither a success nor a failure is recorded. */
	skip?: (error: unknown) => boolean;
	/** Record a failure only when it says the dependency is unreachable,
	 *  refusing the app or out of capacity. For dependencies whose ordinary
	 *  "no" is a thrown error: consent, passkey verification, a mandate's
	 *  signature check. */
	infrastructureOnly?: boolean | readonly string[];
};

const recordOutcome = (
	series: SyncHealthSeries,
	key: string,
	method: string,
	error: unknown,
	options: SyncWatchOptions
) => {
	if (options.skip?.(error)) return;
	const kind = syncFailureKind(error);
	const answersWithErrors = Array.isArray(options.infrastructureOnly)
		? options.infrastructureOnly.includes(method)
		: options.infrastructureOnly === true;
	if (answersWithErrors && !INFRASTRUCTURE.has(kind)) {
		// It answered: a refusal is the dependency working.
		recordSyncSuccess(series, key);
		return;
	}
	recordSyncProblem(series, key, kind);
};

/**
 * Record every method call on a dependency in a series, keyed by the method.
 * Methods run on the object itself; wrapping twice records once.
 */
export const watchSyncCalls = <Target extends object>(
	series: SyncHealthSeries,
	target: Target,
	options: SyncWatchOptions = {}
): Target => {
	const prefix = options.prefix ?? '';
	const marker = Symbol.for(`@absolutejs/sync/watched/${series}/${prefix}`);
	if (Reflect.get(target, marker) === true) return target;
	/* The proxy stands on an empty object that inherits from the dependency,
	 * not on the dependency itself: a frozen store's methods are
	 * non-configurable, and a proxy must return those exactly as they are. */
	const stand: Target = Object.create(target);
	return new Proxy(stand, {
		get: (_stand, property) => {
			if (property === marker) return true;
			const object = target;
			const value: unknown = Reflect.get(object, property, object);
			if (typeof value !== 'function' || typeof property !== 'string')
				return value;
			const key = `${prefix}${property}`;
			return (...args: unknown[]) => {
				let result: unknown;
				try {
					result = Reflect.apply(value, object, args);
				} catch (error) {
					recordOutcome(series, key, property, error, options);
					throw error;
				}
				if (!isThenable(result)) {
					recordSyncSuccess(series, key);
					return result;
				}
				return Promise.resolve(result).then(
					(resolved) => {
						recordSyncSuccess(series, key);
						return resolved;
					},
					(error: unknown) => {
						recordOutcome(series, key, property, error, options);
						throw error;
					}
				);
			};
		}
	});
};

/**
 * Record a store the way Sync packs hand one over: its own methods, and the
 * `reader` and `writer` it gives the engine, all in one series under one name
 * ("comments.getById", "comments.reader.all", "comments.writer.insert").
 * Other properties pass through untouched; wrapping twice records once.
 */
export const watchSyncStore = <Store extends object>(
	series: SyncHealthSeries,
	name: string,
	store: Store,
	options: Omit<SyncWatchOptions, 'prefix'> = {}
): Store => {
	const watched = watchSyncCalls(series, store, {
		...options,
		prefix: `${name}.`
	});
	const parts: Record<string, unknown> = {};
	for (const part of ['reader', 'writer'] as const) {
		const value: unknown = Reflect.get(store, part);
		if (value instanceof Object && typeof value !== 'function')
			parts[part] = watchSyncCalls(series, value, {
				...options,
				prefix: `${name}.${part}.`
			});
	}
	if (Object.keys(parts).length === 0) return watched;
	/* Inherits every other property from the watched store, so methods still
	 * record; only the reader and writer are replaced. */
	const recorded: Store = Object.create(watched);
	for (const [part, value] of Object.entries(parts))
		Object.defineProperty(recorded, part, { enumerable: true, value });
	return recorded;
};

/** Run one call to a dependency and record it: a thrown error by its kind,
 *  a value `accept` refuses as "invalid", anything else as a success. */
export const recordSyncCall = async <Result>(
	series: SyncHealthSeries,
	key: string,
	call: () => Promise<Result> | Result,
	accept: (result: Result) => boolean = () => true,
	skip?: (error: unknown) => boolean
): Promise<Result> => {
	let result: Result;
	try {
		result = await call();
	} catch (error) {
		if (!skip?.(error)) recordSyncFailure(series, key, error);
		throw error;
	}
	if (accept(result)) recordSyncSuccess(series, key);
	else recordSyncProblem(series, key, 'invalid');
	return result;
};
