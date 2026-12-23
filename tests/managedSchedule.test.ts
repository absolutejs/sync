import { test, expect } from 'bun:test';
import { createSyncEngine, createManagedSyncTask } from '../src/engine/core';
const slot = {
	tenant: 't',
	id: 's',
	configuration: 'v1',
	due: 10,
	expires: 100,
	key: 'k',
	generation: 1
};
const dispatch = {
	...slot,
	input: 'v1',
	authorize: async () => {},
	signal: new AbortController().signal
};
test('managed tasks bind the tenant and configuration, then recheck before writes', async () => {
	const engine = createSyncEngine();
	let writes = 0,
		allowed = true;
	engine.registerWriter('table', {
		insert: (data) => {
			writes++;
			return data;
		},
		update: (data) => data,
		delete: () => {}
	});
	const task = createManagedSyncTask({
		...slot,
		engine,
		lookup: async () => 'unknown',
		run: async ({ actions }) => {
			allowed = false;
			await actions.insert('table', {});
		}
	});
	expect(await task.prepare(slot)).toBe('v1');
	expect(engine.listSchedules()).toEqual([]);
	await expect(
		task.execute({ ...dispatch, tenant: 'other' })
	).rejects.toThrow();
	await expect(
		task.execute({
			...dispatch,
			authorize: async () => {
				if (!allowed) throw Error();
			}
		})
	).rejects.toThrow();
	expect(writes).toBe(0);
});
test('a lost transaction acknowledgement never reruns a returned handler', async () => {
	let commits = 0;
	const engine = createSyncEngine({
		transaction: async (work) => {
			await work({});
			commits++;
			throw Error('lost reply');
		}
	});
	engine.registerSchedule({
		name: 'job',
		pattern: '* * * * *',
		retry: { maxAttempts: 2, isRetryable: () => true, backoff: () => 0 },
		run: () => {}
	});
	await expect(engine.runSchedule('job')).rejects.toThrow();
	expect(commits).toBe(1);
});
test('local dispatch rejects concurrent calls and retires replaced retries', async () => {
	const engine = createSyncEngine();
	let attempts = 0;
	const next = { name: 'job', pattern: '* * * * *', run: () => {} };
	engine.registerSchedule({
		...next,
		retry: { maxAttempts: 2, isRetryable: () => true, backoff: () => 0 },
		run: async () => {
			attempts++;
			engine.registerSchedule(next);
			throw Error();
		}
	});
	const first = engine.runSchedule('job');
	await expect(engine.runSchedule('job')).rejects.toThrow('already running');
	await expect(first).rejects.toThrow('changed');
	expect(attempts).toBe(1);
	await engine.runSchedule('job');
});
