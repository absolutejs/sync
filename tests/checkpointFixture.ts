import {
	createSyncCheckpoint,
	createSyntheticCheckpointStore,
	type SyncCheckpointStore
} from '../src/engine/checkpoint';
export const scope = {
	tenant: 't',
	account: 'a',
	source: 's',
	configuration: '1',
	target: 'target'
};
export const baseline = {
	actor: 'operator',
	action: 'adopt' as const,
	expected: 0,
	workersStopped: true as const,
	evidence: 'ticket',
	accepted: 0
};
export async function checkpoint(
	store: SyncCheckpointStore = createSyntheticCheckpointStore({
		synthetic: true
	})
) {
	const cp = createSyncCheckpoint<number>({
		scope,
		store,
		synthetic: true,
		validate: (v) => Number.isSafeInteger(v) && Number(v) >= 0,
		authorize: () => true,
		verifyReview: async () => true
	});
	await cp.review(baseline);
	return cp;
}
