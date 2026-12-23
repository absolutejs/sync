# Collaborative documents in Sync 4.9

This is a breaking change within 4.x. Stop old mutation routes, background senders and editors together. Inventory existing documents, deleted IDs, old operation receipts and unsent edits. Follow [the server receipt migration](managed-48.md) before enabling writes. Do not connect a 4.8 editor to managed documents.

## Server

Install postgresMutationReceiptsMigration and postgresDocumentsMigration with your migration runner. Use one PostgresReceiptDatabase adapter for all three helpers. Configure the managed engine with the verified session scope, authorizeSession, createPostgresSessionFence(db) and createPostgresMutationRunner(db). Use a stable authenticated tenant in that scope. Invalidate sessions on all replicas when permissions change.

```ts
import { defineDocument } from '@absolutejs/sync/engine'
import { createPostgresDocumentStore } from '@absolutejs/sync/postgres'
import { rgaText } from '@absolutejs/sync/crdt'

engine.registerDocument(defineDocument({
  collection: 'notes',
  adapter: rgaText,
  store: createPostgresDocumentStore(db),
  tenant: ctx => verifiedActor(ctx).tenant,
  authorize: checkDocumentPermission,
  verifyText: verifyOfflineEvidence
}))
```

The host supplies checkDocumentPermission(ctx, key, action, request, tx) and verifyOfflineEvidence(tx, key, text, review, prior). Verify the exact actor, document, action and arguments. Deny by default. Recheck document grants inside tx and lock them through commit if they can change separately from session grants. Outside a transaction, check current permission on reads, admission and receipt replay. Restrict adoption and rebase to reviewed maintenance. Enforce body and transport limits. Use protected database storage, including backups.

For custom stores, read returns the authoritative record. lock must serialize the tenant, collection and ID even when absent. save must compare the prior revision and persist any review atomically. Keep the lock, change and operation receipt in one transaction. Only use the registered mutations. Keep the collection name and mutation names reserved. Broadcast invalidations across replicas.

| Operation | Required arguments in addition to id |
| --- | --- |
| notes:create | text, only for a new ID |
| notes:adopt | independently verified visible text as text and review |
| notes:merge | current generation and body in the registered format |
| notes:rebase | current generation, exact revision, unchanged verified text and review |
| notes:delete | current generation and exact revision |

Use unique durable operation IDs. Keep historical IDs reserved in host policy, including deleted or unverifiable legacy IDs. Adopt visible text only, never import untrusted operation history. Review requires operator, reason and an independent evidence reference. Rebase rebuilds from visible text with a fresh generation. Deletion removes the body and permanently reserves the ID. Quarantine old edits and separately review any proposed changes against current text. Never relabel an old state with the new generation.

## Editors

```ts
import { openDocumentSession, createCollaborativeText } from '@absolutejs/sync/client'

const session = await openDocumentSession(parent, 'notes', id, crypto.randomUUID())
const editor = createCollaborativeText({
  session, url, collection: 'notes', id, field: 'body',
  socketTicket, onStorageError: reportStorageFailure
})
```

Use a verified parent from openSyncSession and protected transactional storage. Record each child namespace for recovery. Give every editor mount a fresh child and editor ID. Bind document reads and review checks to the collection and id. Authorize enqueue, dispatch and commit only against current access. For Yjs, Automerge or Loro pass the matching adapter.create as create, including its initial-state argument. Full states travel with edits. Size quotas and storage for that cost.

Enable typing only when ready. Watch unsent and refused. A document change, lost permission, rejection or close can retire the child partition. Parent logout closes all children. Await child.logout() when shutdown needs confirmation. Treat storage failures as unresolved. After a crash, stop workers and run quarantineSyncNamespace with reviewed evidence. Use reviewSyncOperation with the original store and namespace, freshSession from a new verified login of the same principal, and independent evidence of completion or no effect. Reissue only separately approved changes under new IDs. Synthetic fixtures can use syntheticCollaboration on an unmanaged engine and synthetic on the legacy editor.
