/**
 * Every entry a browser bundle can reach must be free of server code: no
 * Elysia, and no `require()`. A single `require()` of an ESM package anywhere
 * in a client graph makes Bun wrap that package in lazy `__esm` inits, which
 * code-split chunks can then read before the init runs (Bun 1.4.x).
 */
import { describe, expect, test } from 'bun:test';
import packageJson from '../package.json';

const FRAMEWORKS = ['react', 'vue', 'svelte', '@angular/core', '@tanstack/db'];

const BROWSER_ENTRIES = [
	{ entry: 'src/client/index.ts', external: FRAMEWORKS },
	{ entry: 'src/client/headlessSync.ts', external: FRAMEWORKS },
	{ entry: 'src/client/runtimeTransport.ts', external: FRAMEWORKS },
	{ entry: 'src/crdt/index.ts', external: FRAMEWORKS },
	{ entry: 'src/adapters/tanstack-db/index.ts', external: FRAMEWORKS },
	{ entry: 'src/react/index.ts', external: FRAMEWORKS },
	{ entry: 'src/vue/index.ts', external: FRAMEWORKS },
	{ entry: 'src/svelte/index.ts', external: FRAMEWORKS },
	{ entry: 'src/angular/index.ts', external: FRAMEWORKS },
	// What `@absolutejs/sync/engine` resolves to under the `browser` condition.
	{
		entry: 'src/engine/browser.ts',
		external: ['typebox', 'typebox/*', '@absolutejs/isolated-jsc']
	}
];

describe('browser entries', () => {
	for (const { entry, external } of BROWSER_ENTRIES) {
		test(`${entry} bundles without Elysia or require()`, async () => {
			const result = await Bun.build({
				entrypoints: [entry],
				// Elysia stays external so an import of it survives tree-shaking and
				// shows up below even when every binding is unused.
				external: [...external, 'elysia', 'elysia/*'],
				metafile: true,
				target: 'browser',
				throw: false
			});
			expect(result.logs.map(String)).toEqual([]);
			expect(result.success).toBe(true);
			const [output] = result.outputs;
			if (output === undefined)
				throw new Error(`${entry} produced no output`);
			const code = await output.text();
			expect(code).not.toContain('elysia');
			expect(code).not.toContain('require(');
			const edges = Object.entries(result.metafile?.inputs ?? {}).flatMap(
				([from, input]) =>
					input.imports.map(
						(edge) => `${from} -> ${edge.path} (${edge.kind})`
					)
			);
			expect(
				edges.filter(
					(edge) =>
						edge.includes('elysia') ||
						edge.endsWith('(require-call)')
				)
			).toEqual([]);
		});
	}

	test('the engine subpath points browser bundlers at the browser build', () => {
		const engine = packageJson.exports['./engine'];
		expect(engine.browser).toBe('./dist/engine/browser.js');
		expect(Object.keys(engine).indexOf('browser')).toBeLessThan(
			Object.keys(engine).indexOf('import')
		);
	});

	test('the server engine entry still mounts syncCdc', async () => {
		const server = await import('../src/engine/index');
		const browser = await import('../src/engine/browser');
		expect(Object.keys(browser).sort()).toEqual(Object.keys(server).sort());
		const engine = server.createSyncEngine();
		expect(() => browser.syncCdc({ engine, synthetic: true })).toThrow(
			'runs only on the server'
		);
		expect(server.syncCdc({ engine, synthetic: true })).toBeDefined();
	});
});

test('client wire types do not pull server declarations into mobile builds', async () => {
	const seen = new Set<string>();
	const visit = async (file: string): Promise<void> => {
		if (seen.has(file)) return;
		seen.add(file);
		const source = await Bun.file(file).text();
		for (const [, path] of source.matchAll(
			/\bfrom\s+['"](\.[^'"]+)['"]/g
		)) {
			if (!path) continue;
			const next = new URL(path + '.ts', Bun.pathToFileURL(file));
			if (await Bun.file(next).exists())
				await visit(Bun.fileURLToPath(next));
		}
	};
	await visit(import.meta.dir + '/../src/client/index.ts');
	expect([...seen].some((s) => s.endsWith('/engine/frames.ts'))).toBe(true);
	expect(
		[...seen].filter((s) => /\/(syncEngine|connection|plugin)\.ts$/.test(s))
	).toEqual([]);
});
