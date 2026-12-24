import { test, expect } from 'bun:test';
import { SQL } from 'bun';
import {
	createMysqlChangeJournal,
	mysqlChangeJournalMigration,
	mysqlTableRevisionsMigration,
	type JournalDatabase
} from '../src/adapters/mysql';
import { auth, exercise } from './cdcFixture';
const url = process.env.ABS_SYNC_TEST_MYSQL_URL;
test.skipIf(!url)(
	'MySQL InnoDB revision triggers and journal sequence follow commit order on separate writers',
	async () => {
		if (!['localhost', '127.0.0.1'].includes(new URL(url!).hostname))
			throw Error('Use a disposable loopback database');
		const sql = new SQL(url!, {
			max: 5,
			tls: { rejectUnauthorized: false }
		});
		const db: JournalDatabase<SQL> = {
			transaction: <R>(run: (tx: SQL) => Promise<R>) =>
				sql.begin((tx) => run(tx as unknown as SQL)) as Promise<R>,
			query: async (tx, q, p) => Array.from(await tx.unsafe(q, p))
		};
		try {
			await sql.unsafe(
				'CREATE TABLE items(id INT PRIMARY KEY) ENGINE=InnoDB'
			);
			for (const q of [
				...mysqlChangeJournalMigration,
				...mysqlTableRevisionsMigration(['items'])
			])
				await sql.unsafe(q);
			await sql.unsafe('INSERT INTO items VALUES (1),(2)');
			await sql.unsafe('UPDATE items SET id=3 WHERE id=1');
			expect(
				Number(
					(
						await sql.unsafe(
							'SELECT revision FROM absolute_sync_table_revisions'
						)
					)[0].revision
				)
			).toBe(3);
			const journal = createMysqlChangeJournal(db, auth());
			await exercise(journal, db);
			const append = (tx: SQL) =>
				journal.append(tx, { changes: [], invalidations: ['a'] });
			const first = Promise.withResolvers<void>(),
				commit = Promise.withResolvers<void>();
			const a = db.transaction(async (tx) => {
				const n = await append(tx);
				first.resolve();
				await commit.promise;
				return n;
			});
			await first.promise;
			let done = false;
			const b = db.transaction(append).then((v) => {
				done = true;
				return v;
			});
			try {
				await Bun.sleep(80);
				expect(done).toBe(false);
				expect(await journal.next(1)).toBeNull();
			} finally {
				commit.resolve();
			}
			expect(await Promise.all([a, b])).toEqual([2, 3]);
			expect((await journal.next(1))?.sequence).toBe(2);
			expect((await journal.next(2))?.sequence).toBe(3);
		} finally {
			await sql.close();
		}
	},
	15000
);
