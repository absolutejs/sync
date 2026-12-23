# Managed Sync 4.8 cutover

This is a breaking update within 4.x. Pin both sides during rollout. Keep unmanaged engines separate. Never mount an unmanaged route as a fallback for a managed request.

## Offline review

1. Stop all writers, drain connections and back up the database. Run the updated postgresMutationReceiptsMigration on the existing schema. An old schema gains format 1 for every historical row. All receipt operations stop while even one format 1 row remains. Restrict the runtime role to approved queries. Keep grant writes and review privileges separate.
2. Inventory format 1 rows by scope and operation_id. Use reviewPostgresReceipt with reviewer, evidence reference, disposition and a trusted verification callback. For adopt, require independent original name, exact args (explicit undefined for omitted) and matching stored result envelope. Old fingerprints conflated omission and null. For fence, confirm the decision independently. This clears the stored result and fingerprint and permanently reserves the key. Do not put customer content in references.
3. Verify the review log, zero unreviewed rows, and all retained keys. Never delete fences or reuse identifiers. Keep historical business changes intact. Backups must retain replay history. Protect database content and backups. Reconcile old in-flight work separately before authorizing anything new.

## Live authority

Configure sessionKey(ctx) and authorizeSession(ctx, operation) together. Derive the current tenant, actor, account, revision and session ID from trusted host state on every call. Validate membership, room, member ID, parameters, destination and arguments as applicable. Check connect, read, subscribe, unsubscribe, mutate, presence-join, presence-set, presence-leave and presence-read. Deny unknown types. Use tenant-qualified room names. Bind changes to new permission revisions. Call engine.invalidateSession(oldKey) on every replica after revocation and invalidateReactivePermissions(collection) after a resource policy change. These calls terminate active subscriptions. Observe onReactiveEnd to clear direct views. Idle checks use reactiveRecheckMs (10–60000 ms, default 30000) with a timeout of at most five seconds. Custom sockets should supply terminate. Managed presence clients must provide sessionKey.

Use protocol 2 headless requests or managed socket envelopes. For Eden helpers provide a fourth argument mapping a request to its original session key for hydrateRoute, or to {sessionKey, operationId} for mutateRoute. The server checks the supplied key against current identity. Managed batch writes use headlessSyncRoute with distinct operation IDs. Each mutation is its own transaction.

## PostgreSQL

Use createPostgresMutationRunner(db) as durableMutations.run, createPostgresSessionFence(db) as durableMutations.fence and the same verified session binding for durableMutations.scope. Provision one absolute_sync_session_grants row per exact scope with a short expires_at. Never reactivate a revoked row. Update revoked_at in the same transaction as any permission loss, including resource permission changes. Ensure every access change serializes on that grant row. Revocation waits for writes already holding the share lock. An earlier revocation blocks the writer. Live checks also run after the handler and before delivery. Invalidate connections after commit.

Use transaction-local table writers. Keep authorization callbacks read-only and bound their latency. Size the pool for authorization reads or use a separate reader pool. Set database lock and statement timeouts. Avoid external effects in a handler. Use a transactional outbox. A lost reply is resolved by exact replay under current permission, never by issuing a new operation ID.

A custom runner must use one transaction for the grant lock, handler and receipt. Invoke the third callback with that transaction before returning an existing receipt. An unchecked replay is rejected. A custom fence returns true only while the exact scope and operation are authorized and the transaction prevents a competing revocation from committing first.
