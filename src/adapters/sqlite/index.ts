export {
	createPollingChangeSource,
	parseOutboxRow
} from '../../engine/pollingSource';
export type {
	OutboxRow,
	PollingChangeSourceOptions
} from '../../engine/pollingSource';
export { createTableRevisionSource } from '../../engine/revisions';
export type { JournalDatabase, SqlJournalOptions } from '../sqlJournal';
import {
	journalMigration,
	revisions,
	sqlJournal,
	type JournalDatabase,
	type SqlJournalOptions
} from '../sqlJournal';
export const sqliteChangeJournalMigration = journalMigration(false);
export const createSqliteChangeJournal = <Tx>(
	db: JournalDatabase<Tx>,
	options: SqlJournalOptions
) => sqlJournal(false, db, options);
export const sqliteTableRevisionsMigration = (tables: string[]) =>
	revisions(false, tables);
