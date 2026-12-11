import type { SyncCdcOptions } from './cdc';

/**
 * Browser stand-in for the server-only `syncCdc` Elysia route. Mount
 * `syncCdc` on your server; the browser build of `@absolutejs/sync/engine`
 * keeps the export so shared code type-checks and links, but calling it here
 * is a mistake.
 */
export const syncCdc = (options: SyncCdcOptions): never => {
	throw new Error(
		`syncCdc (${options.path ?? '/sync/cdc'}) is an Elysia route and runs only on the server; mount it from @absolutejs/sync/engine in your server code.`
	);
};
