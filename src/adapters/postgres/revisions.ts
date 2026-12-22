import type { ChangeSource, EmitChange } from '../../engine/types';
import { recordSyncCall } from '../../healthLog';

const identifier = (value: string) => {
	if (!/^[a-z_][a-z0-9_]{0,62}$/i.test(value))
		throw new TypeError('Invalid PostgreSQL identifier');
	return '"' + value + '"';
};
const qualifiedIdentifier = (value: string) => {
	const parts = value.split('.');
	if (parts.length > 2) throw new TypeError('Expected table or schema.table');
	return parts.map(identifier).join('.');
};
/** Bounded, payload-free change feed for collections using hydrate/refetch.
 * Revisions commit with the source writes. Each table's counter is row-locked,
 * so a later commit cannot hide an earlier uncommitted revision. Does not expose
 * source row values (particularly important for auth/credential tables).
 * Names may be `table` or `schema.table`; subscribe using the same exact name.
 * Unqualified names retain their existing revision keys.
 */
export function postgresTableRevisionsMigration(tables: string[]) {
	const aliases = new Map<string, string>();
	for (const table of tables) {
		qualifiedIdentifier(table);
		const canonical = table.includes('.') ? table : 'public.' + table;
		const previous = aliases.get(canonical);
		if (previous && previous !== table)
			throw new TypeError('Use one revision key per PostgreSQL table');
		aliases.set(canonical, table);
	}
	return `CREATE TABLE IF NOT EXISTS absolute_sync_table_revisions (table_name text PRIMARY KEY, revision bigint NOT NULL DEFAULT 0);
CREATE OR REPLACE FUNCTION absolute_sync_bump_table_revision() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE revision_key text := COALESCE(TG_ARGV[0], TG_TABLE_NAME);
BEGIN
 INSERT INTO absolute_sync_table_revisions(table_name, revision) VALUES (revision_key, 1)
 ON CONFLICT (table_name) DO UPDATE SET revision = absolute_sync_table_revisions.revision + 1;
 PERFORM pg_notify('absolute_sync_revisions', revision_key);
 RETURN NULL;
END; $$;
${[...new Set(tables)]
	.map(
		(
			table
		) => `DROP TRIGGER IF EXISTS absolute_sync_table_revision ON ${qualifiedIdentifier(table)};
CREATE TRIGGER absolute_sync_table_revision AFTER INSERT OR UPDATE OR DELETE OR TRUNCATE ON ${qualifiedIdentifier(table)} FOR EACH STATEMENT EXECUTE FUNCTION absolute_sync_bump_table_revision('${table}');`
	)
	.join('\n')}`;
}

export type PostgresTableRevisionSourceOptions = {
	/** Return ALL tracked table revisions; never page/limit this small metadata set. */
	read: () => Promise<{ table: string; revision: string }[]>;
	/** Low-latency wakeup. Call `wake` for each notification AND whenever the
	 *  listening connection is (re)established — e.g. Bun SQL's
	 *  `sql.listen(channel, wake, wake)` — so a reconnect catches up on what it
	 *  missed. */
	listen?: (
		channel: string,
		wake: () => void
	) => Promise<() => void | Promise<void>>;
	/** Periodic re-read that repairs missed signals. `false` turns it off: with
	 *  a `listen` that wakes on every (re)connect, catch-up happens on
	 *  reconnect and nothing runs on a timer. Default 5000. */
	reconcileMs?: number | false;
	onError?: (error: unknown) => void;
};
/** Only use with refetch collections: emitted rows are revision markers, not
 * domain rows. Consumers declare source table dependencies; the engine computes
 * authorized row diffs from their hydrate results. No client polling required.
 */
export function createPostgresTableRevisionSource(
	options: PostgresTableRevisionSourceOptions
): ChangeSource {
	let stopped = true,
		running = false,
		pending = false;
	let timer: ReturnType<typeof setTimeout> | undefined;
	let unlisten: (() => void | Promise<void>) | undefined;
	let emit: EmitChange;
	let lastError: string | null = null;
	let lastErrorAt: number | null = null;
	const seen = new Map<string, string>();
	const interval = options.reconcileMs ?? 5000;
	if (interval === false && !options.listen)
		throw new TypeError(
			'reconcileMs: false needs a listen that wakes on (re)connect'
		);
	if (interval !== false && (!Number.isFinite(interval) || interval < 100))
		throw new TypeError('reconcileMs must be at least 100');
	const report = (error: unknown) => options.onError?.(error);
	const drain = async () => {
		if (stopped) return;
		if (running) {
			pending = true;
			return;
		}
		running = true;
		clearTimeout(timer);
		try {
			do {
				pending = false;
				const revisions = await recordSyncCall(
					'source',
					'revisions.read',
					() => options.read(),
					Array.isArray
				);
				lastError = null;
				if (stopped) break;
				for (const row of revisions) {
					if (seen.get(row.table) === row.revision) continue;
					await emit(row.table, {
						op: 'update',
						row: { id: row.table, revision: row.revision }
					});
					seen.set(row.table, row.revision);
				}
			} while (pending && !stopped);
		} catch (error) {
			lastError = error instanceof Error ? error.message : String(error);
			lastErrorAt = Date.now();
			report(error);
		} finally {
			running = false;
			if (!stopped && interval !== false)
				timer = setTimeout(() => void drain(), interval);
		}
	};
	return {
		name: 'postgres:table-revisions',
		// The last read failed: the feed check reports it as not receiving.
		state: () => ({
			connected: !stopped && lastError === null,
			lastError,
			lastErrorAt
		}),
		async start(nextEmit) {
			if (!stopped) return;
			stopped = false;
			emit = nextEmit;
			if (options.listen) {
				try {
					unlisten = await options.listen(
						'absolute_sync_revisions',
						() => void drain()
					);
				} catch (error) {
					report(error);
				}
			}
			await drain();
		},
		async stop() {
			stopped = true;
			clearTimeout(timer);
			await unlisten?.();
			unlisten = undefined;
		}
	};
}
