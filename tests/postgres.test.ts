import { test, expect } from 'bun:test';
import { SQL } from 'bun';
import {
	createPostgresChangeJournal,
	postgresChangeJournalMigration,
	postgresTableRevisionsMigration,
	type PostgresReceiptDatabase
} from '../src/adapters/postgres';
import { auth, exercise } from './cdcFixture';
const url = process.env.ABS_SYNC_TEST_DATABASE_URL;
test.skipIf(!url)(
	'Postgres wide rows and TRUNCATE advance revisions, rollback preserves position',
	async () => {
		const sql = new SQL(url!, { max: 4 });
		const schema = 'cdc_' + crypto.randomUUID().replaceAll('-', '');
		const db: PostgresReceiptDatabase<SQL> = {
			transaction: <R>(run: (tx: SQL) => Promise<R>) =>
				sql.begin(async (tx) => {
					await tx.unsafe('SET LOCAL search_path TO ' + schema);
					return run(tx as unknown as SQL);
				}) as Promise<R>,
			query: async (tx, q, p) => Array.from(await tx.unsafe(q, p))
		};
		try {
			await sql.unsafe('CREATE SCHEMA ' + schema);
			await db.transaction(async (tx) => {
				await tx.unsafe(
					'create table items(id integer primary key,body text)'
				);
				await tx.unsafe(postgresChangeJournalMigration);
				await tx.unsafe(postgresTableRevisionsMigration(['items']));
				await tx.unsafe("insert into items values(1,repeat('x',9000))");
				await tx.unsafe('truncate items');
				expect(
					Number(
						(
							await tx.unsafe(
								'SELECT revision FROM absolute_sync_table_revisions'
							)
						)[0].revision
					)
				).toBe(2);
			});
			await exercise(createPostgresChangeJournal(db, auth()), db);
		} finally {
			await sql.unsafe('DROP SCHEMA IF EXISTS ' + schema + ' CASCADE');
			await sql.close();
		}
	}
);
