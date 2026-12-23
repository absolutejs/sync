export type SyncScope = {
	tenant: string;
	source: string;
	target: string;
	account: string;
	configuration: string;
};
export type SyncPending = {
	id: string;
	kind: 'work' | 'invalid';
	payload: unknown;
};
export type SyncSnapshot<T> = {
	commitId: string;
	scope: SyncScope;
	revision: number;
	accepted: T;
	pending?: SyncPending;
	last?: string;
};
export type SyncDecision = {
	action:
		| 'adopt'
		| 'claim'
		| 'block'
		| 'complete'
		| 'no-effect'
		| 'confirm'
		| 'exclude'
		| 'repair'
		| 'resync';
	actor: string;
	evidence: string;
	attempt?: string;
};
export type SyncCheckpointStore = {
	durable: boolean;
	read: (key: string) => Promise<SyncSnapshot<unknown> | null>;
	commit: (
		key: string,
		expected: number,
		next: SyncSnapshot<unknown>,
		decision: SyncDecision
	) => Promise<boolean>;
};
export type SyncReview<T> = {
	expected: number;
	actor: string;
	evidence: string;
	workersStopped: true;
} & (
	| { action: 'adopt' | 'resync'; accepted: T; interrupted?: boolean }
	| { action: 'repair'; attempt: string }
	| { action: 'confirm' | 'exclude'; attempt: string; accepted: T }
);
export type SyncCheckpointOptions<T> = {
	scope: SyncScope;
	store: SyncCheckpointStore;
	synthetic?: true;
	authorize: (scope: SyncScope, step: string) => Promise<boolean> | boolean;
	validate: (value: unknown) => boolean;
	verifyReview: (
		decision: SyncReview<T>,
		prior: SyncSnapshot<T> | null,
		scope: SyncScope
	) => Promise<boolean>;
	verifyNoEffect?: (
		attempt: string,
		error: unknown,
		scope: SyncScope
	) => Promise<string | null>;
};
export type SyncCheckpoint<T> = ReturnType<typeof createSyncCheckpoint<T>>;
function check(ok: unknown): asserts ok {
	if (!ok) throw Error('Sync checkpoint unavailable or stale');
}
const text = (value: unknown) =>
	typeof value === 'string' && value.trim() !== '' && value.trim() === value;
const scopeKey = (s: SyncScope) =>
	JSON.stringify([s.tenant, s.source, s.target, s.account, s.configuration]);
function copy<T>(value: T): T {
	const raw = JSON.stringify(value, (_k, v: unknown) => {
		if (v === undefined) return undefined;
		if (typeof v === 'number') check(Number.isFinite(v));
		check(typeof v !== 'function' && typeof v !== 'symbol');
		return v;
	});
	check(raw && raw.length <= 8388608);
	return JSON.parse(raw);
}
export function createSyntheticCheckpointStore(options: {
	synthetic: true;
}): SyncCheckpointStore {
	check(options.synthetic === true);
	const rows = new Map<string, SyncSnapshot<unknown>>();
	return {
		durable: false,
		read: async (key) => copy(rows.get(key) ?? null),
		commit: async (key, expected, next) => {
			if ((rows.get(key)?.revision ?? 0) !== expected) return false;
			rows.set(key, copy(next));
			return true;
		}
	};
}
export function createSyncCheckpoint<T>(options: SyncCheckpointOptions<T>) {
	const { store, authorize, verifyNoEffect, verifyReview, validate } =
		options;
	const scope = Object.freeze(copy(options.scope));
	const durable = store.durable === true;
	check(
		(durable || options.synthetic === true) &&
			[
				scope.tenant,
				scope.source,
				scope.account,
				scope.configuration,
				scope.target
			].every(text)
	);
	const key = JSON.stringify([scope.tenant, scope.source]);
	const permit = async (step: string) =>
		check((await authorize(scope, step)) === true);
	const load = async () => {
		const row = (await store.read(key)) as SyncSnapshot<T> | null;
		if (row)
			check(
				row.scope.tenant === scope.tenant &&
					row.scope.source === scope.source &&
					Number.isSafeInteger(row.revision) &&
					row.revision > 0 &&
					(!row.pending ||
						(text(row.pending.id) &&
							['work', 'invalid'].includes(row.pending.kind)))
			);
		return row;
	};
	const read = async () => {
		await permit('inspect');
		const row = await load();
		check(
			row &&
				scopeKey(row.scope) === scopeKey(scope) &&
				validate(copy(row.accepted)) === true
		);
		return copy(row);
	};
	const write = async (
		expected: number,
		value: Omit<SyncSnapshot<T>, 'revision' | 'scope' | 'commitId'>,
		decision: SyncDecision
	) => {
		const next = copy({
			...value,
			scope,
			revision: expected + 1,
			commitId: crypto.randomUUID()
		});
		check(
			Number.isSafeInteger(next.revision) &&
				validate(copy(next.accepted)) === true
		);
		await permit(decision.action);
		try {
			check(
				(await store.commit(
					key,
					expected,
					copy(next),
					copy(decision)
				)) === true
			);
		} catch {
			// An acknowledgement can disappear after COMMIT. Only this exact successor proves acceptance.
			const observed = await load();
			check(
				observed && JSON.stringify(observed) === JSON.stringify(next)
			);
		}
		return next;
	};
	const guard = async (id: string, step: string) => {
		await permit(step);
		const current = await read();
		check(current.pending?.id === id && current.pending.kind === 'work');
		return current;
	};
	const begin = async (
		expected: number,
		payload: unknown,
		invalid = false
	) => {
		const previous = await read();
		check(!previous.pending && previous.revision === expected);
		const id = crypto.randomUUID();
		return write(
			expected,
			{
				accepted: previous.accepted,
				pending: {
					id,
					kind: invalid ? 'invalid' : 'work',
					payload: copy(payload)
				}
			},
			{
				actor: 'sync',
				action: invalid ? 'block' : 'claim',
				attempt: id,
				evidence: id
			}
		);
	};
	const finish = async (id: string, value: T) => {
		const row = await guard(id, 'commit');
		return write(
			row.revision,
			{ accepted: value, last: id },
			{ actor: 'sync', action: 'complete', attempt: id, evidence: id }
		);
	};
	const noEffect = async (id: string, error: unknown) => {
		if (!verifyNoEffect) return false;
		const row = await guard(id, 'verify-no-effect');
		const evidence = await verifyNoEffect(id, error, scope);
		if (!evidence || !text(evidence)) return false;
		await write(
			row.revision,
			{ accepted: row.accepted },
			{ actor: 'sync', action: 'no-effect', attempt: id, evidence }
		);
		return true;
	};
	const review = async (input: SyncReview<T>) => {
		const d = copy(input);
		await permit('review');
		const row = await load();
		check(
			d.workersStopped === true &&
				text(d.actor) &&
				text(d.evidence) &&
				d.expected === (row?.revision ?? 0)
		);
		const { actor, evidence, action } = d;
		if (action === 'adopt') check(!row);
		else if (action === 'resync') check(row && !row.pending);
		else {
			check(
				row?.pending &&
					'attempt' in d &&
					d.attempt === row.pending.id &&
					scopeKey(row.scope) === scopeKey(scope)
			);
			check(
				row.pending.kind === 'invalid'
					? action === 'repair' || action === 'exclude'
					: action === 'confirm' || action === 'repair'
			);
		}
		check((await verifyReview(copy(d), copy(row), scope)) === true);
		const accepted = d.action === 'repair' ? row!.accepted : d.accepted;
		const pending =
			'interrupted' in d && d.interrupted
				? {
						id: crypto.randomUUID(),
						kind: 'work' as const,
						payload: { interrupted: true }
					}
				: undefined;
		return write(
			d.expected,
			{ accepted, pending },
			{ actor, evidence, action, attempt: row?.pending?.id }
		);
	};
	return Object.freeze({
		contract: 1 as const,
		durable,
		scope,
		read,
		begin,
		guard,
		finish,
		noEffect,
		review
	});
}

export const syncCheckpointMigration = `
CREATE TABLE IF NOT EXISTS absolute_sync_checkpoints (
  identity text PRIMARY KEY, revision bigint NOT NULL CHECK(revision>0), sealed text NOT NULL
);
CREATE TABLE IF NOT EXISTS absolute_sync_reviews (
  identity text NOT NULL, revision bigint NOT NULL, decision jsonb NOT NULL,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(), PRIMARY KEY(identity,revision)
);`;
export function createPostgresCheckpointStore(options: {
	query: (
		statement: string,
		values: string[]
	) => Promise<readonly Record<string, unknown>[]>;
	codec: {
		seal: (plain: string) => Promise<string>;
		open: (sealed: string) => Promise<string>;
	};
}): SyncCheckpointStore {
	const { query, codec } = options;
	return {
		durable: true,
		read: async (key) => {
			const rows = await query(
				'SELECT revision,sealed FROM absolute_sync_checkpoints WHERE identity=$1',
				[key]
			);
			if (rows.length === 0) return null;
			const [row] = rows;
			check(rows.length === 1 && typeof row?.sealed === 'string');
			const data = JSON.parse(await codec.open(row.sealed));
			check(
				data.key === key && data.value.revision === Number(row.revision)
			);
			return data.value;
		},
		commit: async (key, expected, value, decision) => {
			check(
				Number.isSafeInteger(expected) &&
					expected >= 0 &&
					value.revision === expected + 1
			);
			const plain = JSON.stringify({ key, value });
			const sealed = await codec.seal(plain);
			check(text(sealed) && sealed !== plain);
			const mutation =
				expected === 0
					? 'INSERT INTO absolute_sync_checkpoints(identity,revision,sealed) VALUES($1,$2::bigint+1,$3) ON CONFLICT DO NOTHING'
					: 'UPDATE absolute_sync_checkpoints SET revision=revision+1,sealed=$3 WHERE identity=$1 AND revision=$2::bigint';
			const rows = await query(
				'WITH changed AS (' +
					mutation +
					' RETURNING identity,revision) INSERT INTO absolute_sync_reviews(identity,revision,decision) SELECT identity,revision,$4::text::jsonb FROM changed RETURNING revision',
				[key, String(expected), sealed, JSON.stringify(decision)]
			);
			return (
				rows.length === 1 &&
				Number(rows[0]?.revision) === value.revision
			);
		}
	};
}
