// Static checks only. Never evaluate caller expressions or report option values.
const targets = [
  {
    name: "createCollaborativeText",
    from: "@absolutejs/sync/client",
    fields: {
      synthetic: "boolean",
      onStorageError: "function",
      socketTicket: "function",
      url: "string",
      collection: "string",
      field: "string",
      keyField: "string",
      mutation: "string",
      replica: "string",
      create: "function",
    },
  },
  {
    name: "createSyncClient",
    from: "@absolutejs/sync/client",
    fields: {
      url: "string",
      socketTicket: "function",
      reconnectMs: "number",
      maxReconnectMs: "number",
      onError: "function",
    },
  },
  {
    name: "createSyncCollection",
    from: "@absolutejs/sync/client",
    fields: {
      url: "string",
      collection: "string",
      key: "function",
      reconnectMs: "number",
      maxReconnectMs: "number",
      synthetic: "boolean",
      onError: "function",
    },
  },
  {
    name: "createCdcHandler",
    from: "@absolutejs/sync/engine",
    fields: { resolve: "function", recheck: "function", intervalMs: "number" },
  },
  {
    name: "createJournalConsumer",
    from: "@absolutejs/sync/engine",
    fields: {
      tenant: "string",
      stream: "string",
      durable: "boolean",
      append: "function",
      bounds: "function",
      next: "function",
    },
  },
  {
    name: "createManagedSyncTask",
    from: "@absolutejs/sync/engine",
    fields: {
      tenant: "string",
      id: "string",
      configuration: "string",
      run: "function",
      lookup: "function",
    },
  },
  {
    name: "createPollingChangeSource",
    from: "@absolutejs/sync/engine",
    fields: {
      poll: "function",
      intervalMs: "number",
      maxRows: "number",
      parse: "function",
      onProcessed: "function",
      onError: "function",
      lookup: "function",
    },
  },
  {
    name: "createSyncCheckpoint",
    from: "@absolutejs/sync/engine",
    fields: {
      synthetic: "boolean",
      authorize: "function",
      validate: "function",
      verifyReview: "function",
      verifyNoEffect: "function",
    },
  },
  {
    name: "createSyncEngine",
    from: "@absolutejs/sync/engine",
    fields: {
      syntheticCollaboration: "boolean",
      syntheticCluster: "boolean",
      journalTenant: "function",
      journalPollMs: "number",
      sessionKey: "function",
      authorizeSession: "function",
      instanceId: "string",
      respondToClusterProbes: "boolean",
      changeLogSize: "number",
      transaction: "function",
      reactiveRecheckMs: "number",
      handlerMetrics: "function",
      mutationConcurrency: "number",
      mutationQueueLimit: "number",
    },
  },
  {
    name: "createTransactionalCdc",
    from: "@absolutejs/sync/engine",
    fields: { schemaRevision: "string", verifySchema: "function" },
  },
  {
    name: "defineDocument",
    from: "@absolutejs/sync/engine",
    fields: {
      collection: "string",
      tenant: "function",
      authorize: "function",
      verifyText: "function",
    },
  },
  {
    name: "createMysqlChangeJournal",
    from: "@absolutejs/sync/mysql",
    fields: { transaction: "function", query: "function" },
  },
  {
    name: "createPollingChangeSource",
    from: "@absolutejs/sync/mysql",
    fields: {
      poll: "function",
      intervalMs: "number",
      maxRows: "number",
      parse: "function",
      onProcessed: "function",
      onError: "function",
      lookup: "function",
    },
  },
  {
    name: "createPlatformSyncRuntime",
    from: "@absolutejs/sync/platform",
    fields: {
      onSlow: "function",
      resolveContext: "function",
      resolveTopics: "function",
    },
  },
  {
    name: "createPostgresChangeJournal",
    from: "@absolutejs/sync/postgres",
    fields: { transaction: "function", query: "function" },
  },
  {
    name: "createPostgresDocumentStore",
    from: "@absolutejs/sync/postgres",
    fields: { transaction: "function", query: "function" },
  },
  {
    name: "createPostgresMutationRunner",
    from: "@absolutejs/sync/postgres",
    fields: { transaction: "function", query: "function" },
  },
  {
    name: "createPostgresSessionFence",
    from: "@absolutejs/sync/postgres",
    fields: { transaction: "function", query: "function" },
  },
  {
    name: "createPollingChangeSource",
    from: "@absolutejs/sync/sqlite",
    fields: {
      poll: "function",
      intervalMs: "number",
      maxRows: "number",
      parse: "function",
      onProcessed: "function",
      onError: "function",
      lookup: "function",
    },
  },
  {
    name: "createSqliteChangeJournal",
    from: "@absolutejs/sync/sqlite",
    fields: { transaction: "function", query: "function" },
  },
];
function inspectSync(review, { absent, unknown }) {
  const { call, errors, pending } = review;
  const target = targets.find(
    (entry) => entry.name === call.name && entry.from === call.from,
  );
  for (const [key, kind] of Object.entries(target.fields)) {
    const field = call.argumentField?.(0, key);
    if (!field || field.literal === absent) {
      continue;
    }
    const { literal: value, callback } = field;
    if (value === unknown && callback === unknown) {
      pending.add(key);
      continue;
    }
    const valid = Array.isArray(kind)
      ? kind.includes(value)
      : kind === "function"
        ? callback === true
        : typeof value === kind;
    if (!valid) {
      errors.add(
        "Set " +
          key +
          " to " +
          (Array.isArray(kind) ? "one of " + kind.join(", ") : "a " + kind),
      );
      continue;
    }
    if (["collection"].includes(key) && !(value.trim().length > 0))
      errors.add("Use nonblank text for " + key);
    if (
      ["intervalMs", "maxRows"].includes(key) &&
      !(Number.isSafeInteger(value) && value > 0)
    )
      errors.add("Use a positive integer for " + key);
    if (
      ["reconnectMs", "maxReconnectMs"].includes(key) &&
      !(Number.isSafeInteger(value) && value >= 0)
    )
      errors.add("Use a nonnegative integer for " + key);
  }
  const start = call.literal("reconnectMs"),
    cap = call.literal("maxReconnectMs");
  if (typeof start === "number" && typeof cap === "number" && start > cap)
    review.warnings.add(
      "Review the initial sync reconnect delay against its cap",
    );
  if (
    review.prod &&
    target.fields.synthetic &&
    call.literal("synthetic") === true
  )
    review.warnings.add("Review synthetic sync wiring in production");
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "sync diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(targets, inspectSync);
  },
};
