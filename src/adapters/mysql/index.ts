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
export const mysqlChangeJournalMigration = journalMigration(true);
export const createMysqlChangeJournal = <Tx>(
	db: JournalDatabase<Tx>,
	options: SqlJournalOptions
) => sqlJournal(true, db, options);
export const mysqlTableRevisionsMigration = (tables: string[]) =>
	revisions(true, tables);
