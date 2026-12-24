import {
	createSyncCheckpoint,
	type SyncCheckpointOptions,
	type SyncReview
} from './checkpoint';
export type RevisionSnapshot = {
	schemaRevision: string;
	rows: { table: string; revision: string }[];
};
export type RevisionSourceOptions = Omit<
	SyncCheckpointOptions<RevisionSnapshot>,
	'validate' | 'verifyNoEffect' | 'synthetic'
> & {
	tables: string[];
	read: () => Promise<RevisionSnapshot>;
	listen?: (
		channel: string,
		wake: () => void,
		degraded: () => void
	) => Promise<() => void | Promise<void>>;
};
export type TableRevisionSource = ReturnType<typeof createTableRevisionSource>;
export function createTableRevisionSource(options: RevisionSourceOptions) {
	const { read, listen, authorize } = options;
	if ('reconcileMs' in options)
		throw Error('Use bounded journalPollMs on the engine');
	const tables = [...options.tables].sort();
	const schema = options.scope.configuration;
	if (
		!tables.length ||
		tables.length > 1024 ||
		new Set(tables).size !== tables.length ||
		tables.some((t) => !t.trim())
	)
		throw Error('Invalid CDC tables');
	const valid = (s: RevisionSnapshot) => {
		if (
			!s ||
			s.schemaRevision !== schema ||
			!Array.isArray(s.rows) ||
			s.rows.length !== tables.length ||
			s.rows.some((r) => !r || typeof r.table !== 'string')
		)
			return false;
		const names = s.rows.map((r) => r.table).sort();
		return (
			names.every((name, i) => name === tables[i]) &&
			s.rows.every(
				(r) =>
					typeof r.revision === 'string' &&
					/^(0|[1-9][0-9]{0,18})$/.test(r.revision)
			)
		);
	};
	const checkpoint = createSyncCheckpoint<RevisionSnapshot>({
		scope: options.scope,
		store: options.store,
		authorize: options.authorize,
		verifyReview: options.verifyReview,
		validate: (v) => valid(v as RevisionSnapshot)
	});
	const map = (s: RevisionSnapshot) =>
		new Map(s.rows.map((r) => [r.table, BigInt(r.revision)]));
	let connected = false,
		healthy = false,
		listener = false,
		epoch = 0;
	return Object.freeze({
		schemaRevision: schema,
		tenant: checkpoint.scope.tenant,
		stream: checkpoint.scope.target,
		state: () => ({
			connected,
			healthy,
			listener: listen ? (listener ? 'active' : 'degraded') : 'polling'
		}),
		inspect: checkpoint.read,
		async review(input: SyncReview<RevisionSnapshot>) {
			if (connected) throw Error('Stop CDC before review');
			const d = structuredClone(input);
			if ((await authorize(checkpoint.scope, 'review')) !== true)
				throw Error('CDC review denied');
			if (d.action === 'repair' || ('interrupted' in d && d.interrupted))
				throw Error('Reviewed baseline required');
			const now = await read();
			if (!valid(now) || !valid(d.accepted))
				throw Error('Invalid schema');
			const approved = map(d.accepted);
			if (
				now.rows.some(
					(r) => approved.get(r.table) !== BigInt(r.revision)
				)
			)
				throw Error(
					'Snapshot does not match current schema and revisions'
				);
			return checkpoint.review(d);
		},
		connect(wake: () => void) {
			if (connected) throw Error('Revision source already connected');
			connected = true;
			const token = ++epoch;
			const current = () => token === epoch;
			let unsubscribe: (() => void | Promise<void>) | undefined;
			if (listen)
				void Promise.resolve()
					.then(() => {
						if (!current()) throw Error('Stopped');
						return listen(
							'absolute_sync_revisions',
							() => {
								if (current()) {
									listener = true;
									wake();
								}
							},
							() => {
								if (current()) listener = false;
							}
						);
					})
					.then(async (off) => {
						if (!current()) {
							await off();
							return;
						}
						unsubscribe = off;
						listener = true;
					})
					.catch(() => {
						if (current()) listener = false;
					});
			return {
				stop() {
					if (!current()) return;
					epoch++;
					connected = listener = healthy = false;
					void Promise.resolve()
						.then(() => unsubscribe?.())
						.catch(() => {});
				},
				async block() {
					if (!current()) throw Error('Stopped');
					healthy = false;
					const state = await checkpoint.read();
					if (current() && !state.pending)
						await checkpoint.begin(
							state.revision,
							{ reason: 'journal-schema' },
							true
						);
				},
				async reconcile(
					refresh: (tables: string[]) => Promise<void>,
					live: () => boolean
				) {
					const check = () => {
						if (!current() || !live())
							throw Error('Stale revision scan');
					};
					try {
						const state = await checkpoint.read();
						check();
						if (state.pending) throw Error('Review required');
						const baseline = map(state.accepted);
						const snapshot = structuredClone(await read());
						check();
						if (
							!valid(snapshot) ||
							snapshot.rows.some(
								(r) =>
									BigInt(r.revision) < baseline.get(r.table)!
							)
						) {
							await checkpoint.begin(
								state.revision,
								{ reason: 'schema-or-history' },
								true
							);
							throw Error('CDC resync required');
						}
						const changed = snapshot.rows
							.filter(
								(r) =>
									BigInt(r.revision) > baseline.get(r.table)!
							)
							.map((r) => r.table);
						if (changed.length) {
							const claim = await checkpoint.begin(
								state.revision,
								{ tables: changed }
							);
							check();
							await refresh(changed);
							check();
							// Only advance after all scoped refreshes. A crash retains the claim.
							await checkpoint.finish(
								claim.pending!.id,
								snapshot
							);
						}
						check();
						healthy = true;
					} catch (e) {
						if (current()) healthy = false;
						throw e;
					}
				}
			};
		}
	});
}
