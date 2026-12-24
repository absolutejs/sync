/**
 * @absolutejs/sync engine (Tier 3 — sync engine MVP, server-side).
 *
 * Everything the `@absolutejs/sync/engine` entry exports except the
 * Elysia-bound `syncCdc` route, which `./index` (server) and `./browser`
 * (browser bundles) add on top.
 *
 * Row-level reactive query results on your own database. Hydrate a query's
 * result set once, then maintain it incrementally as rows change and push the
 * diffs to subscribers — instead of refetching the whole query.
 *
 * This entry currently exposes the predicate-matching IVM core
 * ({@link createMaterializedView}); the collection registry, view syncer, diff
 * transport, and client store land here as the read and write paths fill in.
 */

export { syncSessionKey } from '../client/session';
export type { SyncIdentity } from '../client/session';
export { createMaterializedView, isEmptyViewDiff } from './materializedView';
export type {
	MaterializedView,
	MaterializedViewOptions
} from './materializedView';
export { createAggregate } from './aggregate';
export type { Aggregate, AggregateGroup, AggregateOptions } from './aggregate';
export { createEquiJoin } from './equiJoin';
export type { EquiJoin, EquiJoinOptions } from './equiJoin';
export {
	aggregateOp,
	chain,
	filterOp,
	fromRowChange,
	joinNode,
	mapOp,
	materialize,
	orderByOp
} from './dataflow';
export type {
	AggregateOpOptions,
	Change,
	JoinNode,
	JoinNodeOptions,
	Materializer,
	Operator,
	OrderByOptions
} from './dataflow';
export type {
	ChangeSource,
	ChangeSourceState,
	EmitChange,
	SourceProbeResult,
	ParsedChange,
	RowChange,
	RowKey,
	RowOp,
	ViewDiff
} from './types';
export { createPollingChangeSource, parseOutboxRow } from './pollingSource';
export type {
	OutboxRow,
	PollingBatch,
	PollingDelivery,
	PollingChangeSourceOptions
} from './pollingSource';
export { createInMemoryClusterBus } from './cluster';
export type { ClusterBus, ClusterChange, ClusterMessage } from './cluster';
export { createPresenceHub } from './presence';
export type {
	PresenceDiff,
	PresenceHandle,
	PresenceHub,
	PresenceMember
} from './presence';

export { defineCollection, defineJoinCollection } from './collection';
export type {
	CollectionContext,
	CollectionDefinition,
	JoinCollectionDefinition,
	JoinSide
} from './collection';
export { defineReactiveQuery } from './reactive';
export type {
	ReactiveQueryContext,
	ReactiveScope,
	ReactiveQueryDefinition,
	ReadHandle,
	TableReader
} from './reactive';
export { defineGraphCollection, query } from './graph';
export type {
	GraphCollectionDefinition,
	GraphInstance,
	GraphSource,
	GroupByOptions,
	JoinOptions,
	OrderByQueryOptions,
	Query
} from './graph';

export { definePermissions } from './permissions';
export type {
	PermissionsDefinition,
	ReadRule,
	TablePermissions,
	WriteRule
} from './permissions';

export { defineSearchCollection, SEARCH_SCORE_FIELD } from './search';
export type {
	SearchCollectionDefinition,
	SearchHit,
	SearchIndex
} from './search';
export { createTextIndex } from './textIndex';
export type { TextIndexOptions } from './textIndex';
export { createVectorIndex } from './vectorIndex';
export type { VectorIndexOptions, VectorMetric } from './vectorIndex';

export { createManagedSyncTask, defineSchedule } from './schedule';
export type {
	ScheduleContext,
	ScheduleDefinition,
	SyncOccurrence,
	SyncDispatch,
	ManagedSyncOptions
} from './schedule';

export {
	defineSyncPack,
	PackMissingDependencyError,
	PackTableConflictError
} from './pack';
export type { CrdtFieldsMap, RegisteredPack, SyncPack } from './pack';

export { defineMutation } from './mutation';
export type {
	DurableMutationOperation,
	DurableMutationRunner,
	DurableMutationRunResult,
	DurableMutationsOptions,
	MutationActions,
	MutationDefinition,
	MutationExecutionOptions,
	MutationHandler,
	TableWriter,
	TransactionRunner
} from './mutation';

export type {
	BridgeFetchConfig,
	BridgeFetchEndpoint,
	BridgeFetchResponse,
	HandlerMetricsHook,
	HandlerMetricsRecord,
	SandboxConfig
} from './sandbox';

export {
	exponentialBackoff,
	isSerializationFailure,
	RetriesExhaustedError
} from './retry';
export type { ExponentialBackoffOptions, RetryPolicy } from './retry';
export {
	SyncMutationRejectedError,
	SyncMutationRejectionError,
	toSyncMutationRejection
} from '../reconciliation';
export type {
	SyncMutationRejection,
	SyncMutationRejectionErrorOptions,
	SyncMutationRejectionKind
} from '../reconciliation';

export {
	CdcConsumerSlowError,
	createSyncEngine,
	MissedChangesError,
	MutationQueueOverflowError,
	SchemaError,
	SubscriptionLimitError,
	UnauthorizedError
} from './syncEngine';
export type {
	ChangeLogSnapshot,
	CrdtFields,
	LoggedChange,
	StreamChangesOptions,
	SubscribeArgs,
	Subscription,
	SyncEngine,
	SyncEngineOptions
} from './syncEngine';

export { EngineFencedError } from './migrate';
export type {
	EngineSnapshot,
	ExportSnapshotOptions,
	FenceHandle,
	ImportSnapshotOptions,
	MigrationImportResult
} from './migrate';

export type { CrdtMergeable } from '../crdt';
export { defineSchema, field } from './schema';
export type { FieldValidator, SchemaDefinition, TableSchema } from './schema';
export type {
	CollectionInspection,
	CollectionKind,
	EngineActivity,
	EngineInspection,
	EngineMetrics
} from './devtools';

export { headlessSyncRoute, hydrateRoute, mutateRoute } from './routes';
export type { HeadlessSyncRouteOptions, SyncRouteContext } from './routes';

export { createSyncConnection } from './connection';
export type {
	ClientFrame,
	FrameDiff,
	ServerFrame,
	SyncConnection,
	SyncConnectionOptions
} from './connection';

export type { ClusterProbeOptions, ClusterProbeReport } from './clusterProbe';
export { probeSyncDelivery } from './deliveryProbe';
export type {
	DeliveryProbeOptions,
	DeliveryProbeReport
} from './deliveryProbe';
export * from './checkpoint';
export type {
	DocumentOptions,
	DocumentKey,
	DocumentStore,
	DocumentRecord,
	DocumentReview
} from './documents';
export { defineDocument } from './documents';

export * from './journal';
export * from './capture';
export * from './http';
export * from './revisions';
