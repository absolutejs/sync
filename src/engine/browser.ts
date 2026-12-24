/**
 * `@absolutejs/sync/engine` for browser bundles (the `browser` export
 * condition). Same exports as the server entry, but `syncCdc` — an Elysia
 * route that only runs on a server — is a stub here, so the bundle references
 * no Elysia and contains no `require()`.
 */

export * from './core';
export { syncCdc } from './cdc.browser';
export type { SyncCdcOptions } from './cdc';

function serverMigration(): never {
 throw Error("Migration verification runs only on the server");
}
export {serverMigration as captureMigrationInventory,serverMigration as migrationDifference,serverMigration as reconcileOnlineMigration};
