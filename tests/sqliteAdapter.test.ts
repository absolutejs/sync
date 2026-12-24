import { test, expect } from 'bun:test';
import { Database } from 'bun:sqlite';
import {
	createSqliteChangeJournal,
	sqliteChangeJournalMigration,
	sqliteTableRevisionsMigration,
	type JournalDatabase
} from '../src/adapters/sqlite';
import { auth, exercise } from './cdcFixture';
test('SQLite transactional capture, rollback, key changes, rename and delete all', async () => {
	const sql = new Database(':memory:');
	try {
		const db: JournalDatabase<Database> = {
			transaction: async (run) => {
				sql.exec('BEGIN IMMEDIATE');
				try {
					const value = await run(sql);
					sql.exec('COMMIT');
					return value;
				} catch (e) {
					sql.exec('ROLLBACK');
					throw e;
				}
			},
			query: async (tx, q, p) =>
				tx.query(q).all(...(p as string[])) as Record<string, unknown>[]
		};
		sql.exec('create table items(id integer primary key,body text)');
		for (const q of [
			...sqliteChangeJournalMigration,
			...sqliteTableRevisionsMigration(['items'])
		])
			sql.exec(q);
		const revision = () =>
			sql
				.query('SELECT revision FROM absolute_sync_table_revisions')
				.values()[0]![0];
		sql.exec("begin;insert into items values(1,'x');rollback");
		expect(revision()).toBe(0);
		sql.exec(
			"insert into items values(1,'x'),(2,'y');alter table items rename column body to content;update items set id=3 where id=1;delete from items"
		);
		expect(revision()).toBe(5);
		sql.exec('delete from absolute_sync_table_revisions');
		expect(() => sql.exec("insert into items values(1,'x')")).toThrow(
			'revision'
		);
		await exercise(createSqliteChangeJournal(db, auth()), db);
	} finally {
		sql.close();
	}
});
