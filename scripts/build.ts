import { $ } from 'bun';
import { rm } from 'node:fs/promises';

const DIST = 'dist';

await rm(DIST, { force: true, recursive: true });

// Server / Node-target entries (engine + adapters). Peer deps stay external.
const serverBuild = await Bun.build({
	entrypoints: [
		'src/index.ts',
		'src/manifest.ts',
		'src/platform.ts',
		'src/writeBehindCache.ts',
		'src/scheduled.ts',
		'src/testing.ts',
		'src/codeMode.ts',
		'src/engine/index.ts',
		'src/health.ts',
		'src/mcp/index.ts',
		'src/adapters/drizzle/index.ts',
		'src/adapters/prisma/index.ts',
		'src/adapters/postgres/index.ts',
		'src/adapters/mysql/index.ts',
		'src/adapters/sqlite/index.ts'
	],
	external: [
		'elysia',
		'@elysiajs/cron',
		'typebox',
		'typebox/*',
		'drizzle-orm',
		'@absolutejs/isolated-jsc',
		'@modelcontextprotocol/sdk'
	],
	outdir: DIST,
	root: 'src',
	sourcemap: 'linked',
	target: 'bun'
});

if (!serverBuild.success) {
	for (const log of serverBuild.logs) {
		console.error(log);
	}
	process.exit(1);
}

// Browser-target entries (client store + framework primitives). Frameworks stay
// external so each app brings its own copy.
const browserBuild = await Bun.build({
	entrypoints: [
		'src/client/index.ts',
		'src/client/headlessSync.ts',
		'src/client/runtimeTransport.ts',
		'src/crdt/index.ts',
		'src/adapters/tanstack-db/index.ts',
		'src/react/index.ts',
		'src/vue/index.ts',
		'src/svelte/index.ts',
		'src/angular/index.ts'
	],
	external: ['react', 'vue', 'svelte', '@angular/core', '@tanstack/db'],
	outdir: DIST,
	root: 'src',
	sourcemap: 'linked',
	target: 'browser'
});

if (!browserBuild.success) {
	for (const log of browserBuild.logs) {
		console.error(log);
	}
	process.exit(1);
}

// The browser build of `@absolutejs/sync/engine` (the `browser` export
// condition). Sync packs import the engine's define* helpers from code that
// also runs in the browser; this entry has the same exports minus Elysia, so
// those client bundles reference no server code and contain no `require()`.
const engineBrowserBuild = await Bun.build({
	entrypoints: ['src/engine/browser.ts'],
	external: ['typebox', 'typebox/*', '@absolutejs/isolated-jsc'],
	outdir: DIST,
	root: 'src',
	sourcemap: 'linked',
	target: 'browser'
});

if (!engineBrowserBuild.success) {
	for (const log of engineBrowserBuild.logs) {
		console.error(log);
	}
	process.exit(1);
}

await $`tsc --emitDeclarationOnly --project tsconfig.build.json`;
await $`absolute-manifest emit`;

// Inferred dynamic import types can introduce a server dependency even when
// every source import is client-safe. Check the emitted surface too.
for (const path of new Bun.Glob('client/**/*.d.ts').scanSync(DIST)) {
	const types = await Bun.file(DIST + '/' + path).text();
	if (/(?:from\s+|import\s*\(\s*)['"]\.\.(?:\/(?:index|engine\/(?:connection|syncEngine)))?['"]/.test(types)) {
		throw new Error('Server declarations leaked into ' + path);
	}
}
