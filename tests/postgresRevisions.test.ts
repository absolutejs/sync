import { test, expect } from 'bun:test';
import { postgresTableRevisionsMigration } from '../src/adapters/postgres/revisions';
test('revision migrations reject unsafe table names and capture statements without row payloads', () => {
	expect(() =>
		postgresTableRevisionsMigration(['tasks; DROP TABLE users'])
	).toThrow();
	const sql = postgresTableRevisionsMigration(['tasks', 'tasks']);
	expect(sql.match(/CREATE TRIGGER/g)?.length).toBe(1);
	expect(sql).toContain('OR TRUNCATE');
	expect(sql).not.toContain('row_to_json');
});
test('schema-qualified revisions retain distinct subscription keys', async () => {
	const sql = postgresTableRevisionsMigration([
		'management_agent.runs',
		'another_agent.runs',
		'tasks'
	]);
	expect(sql).toContain('ON "management_agent"."runs"');
	expect(sql).toContain(
		"absolute_sync_bump_table_revision('management_agent.runs')"
	);
	expect(sql).toContain(
		"absolute_sync_bump_table_revision('another_agent.runs')"
	);
	expect(sql).toContain("absolute_sync_bump_table_revision('tasks')");
	expect(sql).toContain('COALESCE(TG_ARGV[0], TG_TABLE_NAME)');
	for (const table of [
		'a.b.c',
		'.runs',
		'a.',
		"a.runs'); SELECT 1;--",
		'a'.repeat(64)
	])
		expect(() => postgresTableRevisionsMigration([table])).toThrow();
});
test('ambiguous public table aliases cannot silently replace a subscription trigger', () => {
	expect(() =>
		postgresTableRevisionsMigration(['tasks', 'public.tasks'])
	).toThrow();
});
