/**
 * `@absolutejs/sync/engine` for servers (Bun, Node). Browser bundlers resolve
 * the same subpath to `./browser` through the `browser` export condition, so
 * sync packs that define collections in shared code never pull Elysia into a
 * client bundle.
 */

export * from './core';
export { syncCdc } from './cdc';
export type { SyncCdcOptions } from './cdc';
export * from './migration';
