# @absolutejs/sync

Reactive data primitives for [Elysia](https://elysiajs.com) and the AbsoluteJS
ecosystem — kill polling and keep a remote store off your hot path, **on your own
database and ORM** (Drizzle _or_ Prisma, any DB they support).

## Breaking polling migration in 4.5.0

Existing 4.x ranges can install this change. Pin 4.4.2 until cutover. Stop old
workers, preserve the outbox and independently verify the last accepted sequence.
Remove `startSeq`. Import the following helpers from `@absolutejs/sync/engine`.

1. Apply `syncCheckpointMigration` and use `createPostgresCheckpointStore({query, codec})`
   with primary reads and a host authenticated encryption codec. Alternative durable
   stores must atomically compare revisions and record every decision. Use opaque
   identifiers and evidence references only in the audit log. Memory requires
   explicit synthetic mode on both store and checkpoint.
2. Use `createSyncCheckpoint<number>({scope,store,authorize,validate,verifyReview})`.
   Bind verified tenant, source, target, account and configuration revision. Recheck
   permission on each callback. Validate nonnegative safe integers. Verify operator,
   stopped workers and exact independent evidence inside verifyReview.
3. Call `checkpoint.review({action:'adopt',expected:0,actor,evidence,workersStopped:true,accepted:watermark})`.
   Mark interrupted imports with `interrupted:true`. For missing history use a
   verified full baseline. A scope change requires reviewed resync after resolving
   pending work. Never bootstrap an unknown cursor to zero automatically.
4. Pass checkpoint to createPollingChangeSource. Poll a commit-ordered prefix
   strictly after the watermark, up to maxRows (default 1000), using JSON rows
   under 4 Mi characters per batch. Sequence gaps are permitted only when no
   earlier row can still commit. Await all effects and onProcessed before pruning.

Check read().pending after failure. Supply lookup for authoritative acceptance of
the exact batch including acknowledgement. Only an explicitly durable idempotent
receiver may replay the same delivery ID and payload. It owns deduplication of
every effect, including partial delivery. Otherwise stop workers and review the
exact expected revision and attempt. Confirm verified acceptance or repair after
proof of no effect. Invalid pages require repair or an audited exclusion through
a verified watermark. Stop aborts new dispatch but cannot undo a started effect.
Run `bash tests/verifyCheckpoints.sh tests/checkpoints.test.ts` with Docker.

## Platform-managed runtime

Platforms can supply bounded Sync lifecycle settings without inventing their
own environment parser or plugin assembly. Declare one
`ABSOLUTE_SYNC_RUNTIME` JSON value, then let the application register its own
collections, permissions, writers, and authentication on the returned runtime:

```ts
import { Elysia } from 'elysia';
import { createPlatformSyncRuntime } from '@absolutejs/sync/platform';
import { createCommentsPack } from '@absolutejs/sync-pack-comments';
import { createPostgresClusterBus } from '@absolutejs/sync-bus-pg';

const managedSync = createPlatformSyncRuntime({
	clusterBus: createPostgresClusterBus({ sql }),
 engineOptions: { journal, journalTenant, sessionKey, authorizeSession, durableMutations },
	packs: [createCommentsPack({ store: commentsStore })],
	resolveContext: (request) => authenticate(request)
});

await managedSync.ready;
new Elysia().use(managedSync.app).listen(3000);

// During graceful shutdown:
await managedSync.dispose();
```

The platform contract controls paths, reconnect history, mutation pressure,
slow-client behavior, and stable instance identity. A fixed
`/.well-known/absolute/sync` endpoint lets the runtime host fail readiness when
an opted-in release forgot to mount the returned app, or while its declared
cluster bus is disconnected. Its response reports the connected cluster posture
and registered packs, so operators can verify the application assembled the
capabilities it declared. The platform never owns
application schemas or authorization rules, so the project remains portable
and can construct `@absolutejs/sync` explicitly outside managed hosting.

- **`createReactiveHub` + `sync` plugin** — push-on-change over SSE. A view
  subscribes to the topics its data depends on; a mutation publishes those topics;
  subscribers refetch (or read the pushed payload) the instant data changes.
- **ORM adapters (`/drizzle`, `/prisma`)** — _derive_ those topics automatically
  from a query, so you stop hand-naming them. A read maps to a `table` topic (or a
  `table:key` row topic for a primary-key lookup); a mutation publishes the matching
  topics.
- **`createLiveQuery`** — a client query that hydrates once, then refetches whenever
  one of its topics fires. Framework-agnostic (`get` + `subscribe`).
- **Sync engine (`/engine`, `/postgres`)** — row-level reactive query results:
  hydrate a collection once, then maintain it from `{ added, removed, changed }`
  diffs over a WebSocket, with optimistic mutations, an offline queue, and access
  control. CDC catches out-of-band writes; aggregations are incremental.
- **`createWriteBehindCache`** — an in-memory hot cache with write-behind
  persistence, so a latency-sensitive hot path doesn't pay a round-trip to a remote
  store on every read/write.

Unlike Convex, ElectricSQL, or Zero, it does **not** own or replicate your database
— it stays a _library_ over the store, ORM, and transport you already have. Tier 1/2
keep granularity deliberately coarse (table/row topics, refetch on change); the Tier
3 engine adds true row-level diffs and optimistic writes. Single-table filtered
queries are matched incrementally; joins (inner and left), aggregations, and
top-N ordering are maintained incrementally through a composable operator graph
(`query(...).filter().join().leftJoin().groupBy().orderBy()`).
`orderBy({ limit, offset })` accepts either fixed numbers or functions of the
subscription params/context, so each subscriber can hold a different live page.

> Status: **1.0** — public API frozen across all subpaths. See
> [`CHANGELOG.md`](./CHANGELOG.md). Tier 1 (hub, SSE plugin, browser subscriber,
> write-behind cache), Tier 2 (Drizzle + Prisma topic adapters, `createLiveQuery`),
> and Tier 3 (sync engine: collections, WebSocket diff transport, optimistic
> mutations + offline queue, a local-first client cache, declarative row-level
> permissions, schema validation + lazy migrations, live full-text + vector
> search, scheduled functions, a live devtools dashboard, conflict-free
> collaborative editing (CRDTs), CDC for Postgres/MySQL/SQLite, incremental
> aggregations + joins, and a declarative operator graph) are in place.
> Operator-grade primitives also shipped — **point-in-time replay**
> (`engine.replayTo`, 1.22; clickable Replay panel in `syncDevtools`, 1.23) and
> **tenant migration** (`engine.fence` / `exportSnapshot` / `importSnapshot`,
> 1.24). Everything ships as subpaths of this one package. See
> [Substrate complete (G1–G7)](https://absolutejs.com/documentation/substrate-audit)
> for the consolidated record of the seven cross-cutting substrate gaps and
> what closed each.

## Install

```bash
bun add @absolutejs/sync
```

`elysia` is an optional peer (only needed for the `sync` plugin). The Drizzle adapter
expects `drizzle-orm` if you use it; the Prisma adapter needs no Prisma import at all.

## Reactive push — kill the polling loop

```ts
// server
import { Elysia } from 'elysia';
import { createReactiveHub, sync } from '@absolutejs/sync';

const hub = createReactiveHub();

new Elysia()
	.use(sync({ hub })) // serves SSE at GET /sync?topics=a,b,c
	.post('/orders', async ({ body }) => {
		const order = await db.orders.insert(body); // your Drizzle/Prisma write
		hub.publish('orders'); // notify everyone watching "orders"
		hub.publish(`orders:${order.id}`); // …and this one specifically
		return order;
	})
	.listen(3000);
```

```ts
// browser
import { createSyncSubscriber } from '@absolutejs/sync/client';

const sub = createSyncSubscriber({
	topics: ['orders', 'orders:*'], // trailing * matches by prefix
	onEvent: (event) => {
		// data changed — refetch instead of polling on a timer
		if (event.topic.startsWith('orders')) refetchOrders();
	}
});
// sub.close() when the view unmounts
```

`resolveTopics` on the plugin lets you derive a connection's topics from the session
or auth instead of trusting the client's `?topics=`.

## ORM auto-reactivity — stop hand-naming topics

The adapters turn a query into the topics it touches, so reads and writes line up
automatically. Same function names for both ORMs; pick the matching subpath.

```ts
// server — Drizzle
import { eq } from 'drizzle-orm';
import { deriveReadTopics, publishWhere } from '@absolutejs/sync/drizzle';

new Elysia()
	.use(sync({ hub }))
	.get('/api/orders', () => db.select().from(orders)) // list -> topic "orders"
	.patch('/api/orders/:id', async ({ params, body }) => {
		const id = Number(params.id);
		await db.update(orders).set(body).where(eq(orders.id, id));
		publishWhere(hub, orders, eq(orders.id, id), { op: 'update' });
		// publishes "orders" and "orders:<id>"
	});
```

```ts
// browser — createLiveQuery + Prisma topic derivation (just a model name, no deps)
import { createLiveQuery, jsonFetcher } from '@absolutejs/sync/client';
import { deriveReadTopics } from '@absolutejs/sync/prisma';

const orders = createLiveQuery({
	topics: deriveReadTopics('order').topics, // ['order']
	fetcher: jsonFetcher('/api/orders')
});

orders.subscribe((state) => render(state.data)); // refetches on every order change
// orders.close() when the view unmounts
```

Pass `shared: true` (to `createLiveQuery` or `createSyncSubscriber`) so every live
query on the page rides one multiplexed SSE connection per endpoint instead of a
private stream each — browsers cap HTTP/1.1 connections per host at six, and an
open stream holds one for its whole life.

`createLiveQuery` is a small observable store: `get()` for the current
`{ data, error, loading, fetching }`, `subscribe(listener)` for changes (plugs
straight into React's `useSyncExternalStore`), plus `refetch()` and `close()`. It
supersedes overlapping fetches (last write wins), re-hydrates on reconnect, and takes
`initialData` (SSR seed), `manual`, and `debounceMs`.

What the adapters derive:

- `deriveReadTopics(orders)` → `{ topics: ['orders'], rowLevel: false }`
- `deriveReadTopics(orders, eq(orders.id, 5))` → `{ topics: ['orders:5'], rowLevel: true }`
- anything more complex (joins, `and`/`or`, ranges, `in`, non-key columns) falls back
  to the table topic — over-invalidating rather than missing an update.
- Write side: `publishChange` (explicit keys), `publishRows` (keys from a mutation's
  returned/created records), `publishWhere` (keys from an update/delete filter).

The Prisma adapter parses Prisma's plain `where`/result objects, so it needs no
`@prisma/client` import; the Drizzle adapter reads the schema's table objects.

## Live collections — the sync engine (Tier 3)

Row-level reactive results: the client holds a collection and the server pushes
`{ added, removed, changed }` diffs over a WebSocket, instead of refetching. Define
a collection once (the filter powers both the DB hydrate and the incremental
matcher), expose it over `syncSocket`, and drive changes from mutations.

Installed apps and service workers can use the same engine without holding a
WebSocket open. `syncSocket()` automatically mounts an authenticated, finite
HTTP exchange at `/__absolute/sync/background`: durable mutations execute in
order, then declared collections return a snapshot or cursor catch-up and
immediately unsubscribe. When `@absolutejs/auth` is mounted first, bearer
requests and first-frame socket tickets automatically resolve to the same typed
`{ authPrincipal, user }` context. Browser PWAs may use their existing HTTP-only
session only through an exact-same-origin JSON `POST`; Origin and Fetch Metadata
are checked before Auth is consulted. Native work still requires Bearer. The
no-store `POST /__absolute/sync/principal` returns only the opaque active
IndexedDB namespace for the PWA bootstrap. An existing `resolveContext` is
reused for Bearer work; custom auth can instead provide
`headless.resolveContext`. Set `headless: false` to opt out,
`headless.principalPath: false` to disable the PWA session bridge, or configure
the paths and request limits.

The lower-level `headlessSyncRoute(engine, { resolveContext })` remains available
for unusual server composition. The client-side `runHeadlessSync` helper
performs the matching bounded transaction against any `SyncLocalStore`; native
adapters may implement the same v1 wire contract without running application
JavaScript.

```ts
// server
import { Elysia } from 'elysia';
import { createSyncSocketController, syncSocket } from '@absolutejs/sync';
import { createSyncEngine, defineMutation } from '@absolutejs/sync/engine';
import { prismaCollection } from '@absolutejs/sync/prisma';

// `transaction` runs every mutation in your DB's transaction (any ORM), so its
// writes are ACID and the diff is emitted only after the commit.
const engine = createSyncEngine({
	transaction: (run) => prisma.$transaction(run)
});

engine.register(
	prismaCollection({
		name: 'orders',
		where: (params) => ({ userId: params.userId, status: 'open' }), // written once
		find: (where) => prisma.order.findMany({ where }),
		authorize: (params, ctx) => params.userId === ctx.userId // never leak rows
	})
);

// Teach the engine how to persist the table once — now writes auto-emit. The
// third arg is the transaction handle, so the write joins the mutation's tx.
engine.registerWriter('orders', {
	insert: (data, ctx, tx) =>
		tx.order.create({ data: { ...data, userId: ctx.userId } }),
	update: (data, _ctx, tx) =>
		tx.order.update({ where: { id: data.id }, data }),
	delete: (row, _ctx, tx) => tx.order.delete({ where: { id: row.id } })
});

engine.registerMutation(
	defineMutation({
		name: 'createOrder',
		// Persists AND goes live in one step — you can't forget to emit, and the
		// diff carries the stored row (db-assigned id). Commits atomically.
		handler: (args, ctx, actions) => actions.insert('orders', args)
	})
);

const socketController = createSyncSocketController();

new Elysia()
	.use(
		syncSocket({
			controller: socketController,
			engine,
			resolveContext: (data) => ({ userId: data.userId })
		})
	)
	.listen(3000);

// After a blue-green load-balancer switch, permanently drain the old slot.
// Current and late sockets receive RFC 6455 code 1012 and reconnect cleanly.
socketController.drain();
```

Browser and installed-app clients that cannot set an `Authorization` header on
the WebSocket upgrade can authenticate with a short-lived one-time ticket. The
ticket is fetched over authenticated HTTPS, sent as the first socket frame, and
never appears in a URL. A non-secret query hint tells the server to wait for the
first frame. When the Auth application is mounted before `syncSocket`, Auth
supplies the issuer/store/consumer and Sync owns only the transport handshake.

```ts
const client = createSyncClient({
	url: 'wss://app.example/sync/ws',
	socketTicket: () => mobileAuth.socketTicket()
});

new Elysia().use(authApplication).use(syncSocket({ engine }));
```

Each reconnect invokes `socketTicket` again. The server rejects malformed,
expired, replayed, or missing tickets with close code `4401`; unauthenticated
sockets also have a bounded first-frame timeout.

AbsoluteJS native shells install the ticket supplier through Sync's scoped
client runtime registry. Existing `createSyncClient({ url })` calls therefore
send a fresh one-time ticket on every native connection without putting a token
in the URL or requiring application changes. An explicit `socketTicket` option
always takes precedence, and browser/server runtimes remain unchanged.

```ts
// browser
import { createSyncCollection } from '@absolutejs/sync/client';

const orders = createSyncCollection({
	url: 'ws://localhost:3000/sync/ws',
	collection: 'orders',
	params: { userId }
});

orders.subscribe((state) => render(state.data)); // live: diff-driven, auto-reconnect

// optimistic write — instant UI, reconciled (or rolled back) by the server
await orders.mutate({
	name: 'createOrder',
	args: { total: 42 },
	optimistic: (draft) => draft.set({ id: tempId, total: 42, status: 'open' })
});
```

TanStack DB can own the client-side collection graph while Absolute Sync handles
the live transport:

```ts
import { createCollection } from '@tanstack/db';
import { createSyncTanStackCollectionOptions } from '@absolutejs/sync/tanstack-db';

type Order = { id: string; total: number; status: string };

const orders = createCollection(
	createSyncTanStackCollectionOptions<Order>({
		id: 'orders',
		url: 'ws://localhost:3000/sync/ws',
		collection: 'orders',
		getKey: (order) => order.id,
		mutations: {
			insert: 'createOrder',
			update: 'updateOrder',
			delete: 'deleteOrder'
		}
	})
);
```

- **Incremental vs refetch.** A single-table filtered collection is matched
  incrementally (only the changed rows move). Joins/aggregations and filters the
  matcher can't evaluate fall back to a correct re-hydrate. `createAggregate`
  (`/engine`) maintains `count`/`sum`/`avg`/`min`/`max` + `groupBy` incrementally.
- **Out-of-band writes.** Use [verified table revisions or exact batches](#cdc-migration-in-411).
- **Offline & local-first.** Pending mutations replay on reconnect; pass `storage`
  (e.g. `localStorageMutationStorage`) to let unconfirmed writes survive a reload.
  Pass `cache` (`localStorageCollectionCache` or `indexedDbCollectionCache`) to
  persist the confirmed rows too — reads are then instant on reload and available
  offline, and the socket resumes from the cached version (a catch-up diff if the
  server's changelog still covers it, a fresh snapshot otherwise).
- **Access control is mandatory.** Each collection's `authorize` gates subscribe and
  its filter scopes rows, so a change to a row a caller can't see never reaches them.
- **Declarative permissions.** Instead of restating a row filter across `authorize`,
  `hydrate`, and `match`, register row-level rules once with `definePermissions` and
  the engine enforces them: `read` rules filter every row emitted (initial snapshot,
  incremental diff, catch-up, one-shot hydrate, and a reactive query's `ctx.db`
  reads); `insert`/`update`/`delete`/`write` rules gate the mutation actions. For
  `update`/`delete` the rule is checked against the _existing_ row (loaded via the
  table's reader), so it can't be spoofed by the client payload.

    ```ts
    const engine = createSyncEngine({
    	permissions: definePermissions<{ userId: number }>({
    		tasks: {
    			read: (ctx, row) => row.userId === ctx.userId, // see only your rows
    			write: (ctx, row) => row.userId === ctx.userId // touch only your rows
    		}
    	})
    });
    ```

- **Live search.** A `defineSearchCollection` is a full-text or vector index kept
  live from a table's change feed. The subscription's `params` are the query (a
  string for keyword search, an embedding for similarity); the ranked top-K stream
  back as an ordinary collection and re-rank as rows change. Read permissions on
  the source table still scope a caller's hits. Standalone, `createTextIndex` and
  `createVectorIndex` are reusable (e.g. RAG retrieval with `@absolutejs/rag`).

    ```ts
    // server
    engine.registerSearch(
    	defineSearchCollection<Doc>({
    		name: 'docSearch',
    		table: 'docs',
    		index: () =>
    			createTextIndex({
    				key: (d) => d.id,
    				fields: ['title', 'body']
    			}),
    		source: () => db.select().from(docs), // the corpus to index
    		key: (d) => d.id
    	})
    );

    // client — params are the query; each result row carries `_score`
    const results = createSyncCollection<Doc>({
    	url,
    	collection: 'docSearch',
    	params: 'quick brown fox' // a vector for createVectorIndex
    });
    ```

- **Scheduled functions.** Register server-side work that runs on a cron pattern;
  whatever it writes via `ctx.actions` goes live through the change feed (and it can
  read current state via `ctx.db`). Cron decides _when_ (via `@elysiajs/cron`, an
  optional peer); the engine makes the effect _live_. It doesn't reinvent jobs —
  for durable, retryable work a schedule can `enqueue` into
  [`@absolutejs/queue`](https://github.com/absolutejs/queue).

    ```ts
    import { scheduled } from '@absolutejs/sync/scheduled';

    engine.registerSchedule({
    	name: 'digest',
    	pattern: '0 8 * * 1', // Mondays 08:00 (6-field for seconds: '*/5 * * * * *')
    	run: async ({ db, actions }) => {
    		const stale = await db.all('reports');
    		await actions.insert('digests', {
    			id: crypto.randomUUID(),
    			at: Date.now()
    		});
    		// or: queue.enqueue('email.send', { … }) for durable delivery
    	}
    });

    new Elysia().use(syncSocket({ engine })).use(scheduled({ engine })); // wires cron
    ```

## Write-behind cache — keep a remote store off your hot path

```ts
import { createWriteBehindCache } from '@absolutejs/sync';

const sessions = createWriteBehindCache({
	load: (id) => db.sessions.get(id), // read-through on a miss
	persist: (id, value) => db.sessions.set(id, value), // coalesced background write
	remove: (id) => db.sessions.delete(id),
	debounceMs: 250,
	evict: (value) => value.status === 'closed' // drop terminal entries
});

sessions.set('s1', next); // synchronous; persists ~250ms later
// A failed persist is retried with backoff (up to `maxRetryMs`, default 30 s)
// and recorded as `write-behind:<name>.persist` under `sync_pack_stores`.
const current = await sessions.get('s1'); // from memory
await sessions.flush(); // on shutdown
```

This is what `@absolutejs/voice` uses to keep its per-audio-frame session state in
memory while the Drizzle/Postgres store stays the durable source of truth — without
it, ~3 store round-trips every 20ms ran the voice pipeline far slower than real time.

## Connection broker — one upstream pool, many tenants

BYO-Postgres multi-tenancy has a sharp edge: one shard hosting 50 customers, each
spawning its own PG pool, instantly exceeds a managed provider's connection limit
(Supabase, Neon, RDS all cap you long before 50 × pool-size). `createConnectionBroker`
multiplexes ONE upstream connection budget across every tenant on the shard — a
global in-use cap, optional per-tenant budgets, FIFO queueing with timeouts when at
cap, and idle harvesting so a burst doesn't pin connections forever. No pgbouncer
sidecar to run.

The broker never imports a DB driver — `create`/`destroy` are yours, so it wraps
postgres-js, `Bun.sql`, or anything that opens a connection:

```ts
import postgres from 'postgres';
import { createConnectionBroker } from '@absolutejs/sync';

const broker = createConnectionBroker({
	create: () => postgres(process.env.DATABASE_URL!, { max: 1 }),
	destroy: (sql) => sql.end(),
	maxTotal: 20, // the whole shard shares 20 upstream connections
	maxPerTenant: 3, // one noisy tenant queues against its own budget
	idleReleaseMs: 30_000, // harvest idle connections after a burst
	acquireTimeoutMs: 5_000, // reject (LeaseTimeoutError) instead of hanging
	validate: (sql) => sql`select 1`.then(() => true).catch(() => false)
});

// Per-tenant work leases from the shared budget:
const rows = await broker.withLease(
	tenantId,
	(sql) => sql`select * from orders where tenant = ${tenantId}`
);

// Or hold a lease across several statements:
const { conn, release } = await broker.lease(tenantId);
try {
	/* ... */
} finally {
	release(); // idempotent; hands the connection to the next queued waiter
}

// Shutdown: stop new leases, wait for outstanding work, close idle connections.
await broker.drain();
await broker.dispose();
```

Released connections return to a LIFO idle pool (the warmest connection is reused
first) and are handed to queued waiters immediately. `broker.metrics()` returns an
operator-shaped snapshot (`inUse`, `idle`, `queued`, `byTenant`, cumulative
lease/timeout/create/destroy counters), and a `tracerProvider` traces every lease as
a `sync.broker_lease` span carrying `abs.tenant` and the queue wait in milliseconds.

This pairs with the tenant-per-engine hosting pattern: each tenant's writers and
readers call `broker.withLease(tenant, ...)` instead of owning a pool, so adding a
tenant to a shard adds zero standing connections.

## API

### `@absolutejs/sync`

| Export                                                                                                                                                 | What it is                                                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------------------------------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `createReactiveHub()`                                                                                                                                  | In-memory topic pub/sub (`publish`, `subscribe`, `subscriberCount`).                                                                                                                                                                                                                                                                                         |
| `sync({ hub, path?, resolveTopics?, heartbeatMs? })`                                                                                                   | Elysia plugin: SSE stream of hub events.                                                                                                                                                                                                                                                                                                                     |
| `syncSocket({ engine, path?, resolveContext?, authenticate?, headless? })`                                                                             | Elysia WebSocket plugin plus the finite `/__absolute/sync/background` HTTP route. Detects the `@absolutejs/auth` bridge automatically. `headless: false` opts out; custom auth may provide `headless.resolveContext`.                                                                                                                                        |
| `createSyncSocketController()`                                                                                                                         | Host control plane for blue-green drains. Pass it as `syncSocket({ controller, engine })`, then call `controller.drain()` on the old slot to close current and late sockets with code 1012 while clients reconnect through the switched load balancer.                                                                                                       |
| `scheduled({ engine, prefix?, onError? })` _(`/scheduled` subpath)_                                                                                    | Elysia plugin: fires the engine's registered schedules on their cron patterns (via `@elysiajs/cron`). Kept off the main entry so `syncSocket` needs no cron dep.                                                                                                                                                                                             |
| `syncDevtools({ engine, path?, snapshotMs? })`                                                                                                         | Elysia plugin: a live devtools dashboard (collections, subscription counts, mutations, schedules, change feed) over SSE. Backed by `engine.inspect()` + `engine.onActivity()`. **1.23** also exposes a Point-in-time replay panel (datetime picker + tables filter) and a `GET <path>/replay?at=<ms>&tables=<csv>` JSON endpoint wrapping `engine.replayTo`. |
| `createWriteBehindCache({ load, persist, remove?, debounceMs?, evict?, onPersistError? })`                                                             | In-memory cache + write-behind persistence.                                                                                                                                                                                                                                                                                                                  |
| `createConnectionBroker({ create, maxTotal, maxPerTenant?, idleReleaseMs?, acquireTimeoutMs?, validate?, destroy?, onError?, now?, tracerProvider? })` | Multiplex one upstream connection budget across many tenants: `lease`/`withLease`/`metrics`/`drain`/`dispose`. Throws `LeaseTimeoutError` / `ConnectionBrokerDrainedError` (both exported).                                                                                                                                                                  |

### `@absolutejs/sync/client`

| Export                                                         | What it is                                                                                                                                                                                                                                                             |
| -------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `createSyncSubscriber({ topics, onEvent, url? })`              | Browser SSE client.                                                                                                                                                                                                                                                    |
| `createLiveQuery({ topics, fetcher, ... })`                    | Hydrate-once, refetch-on-event observable query store.                                                                                                                                                                                                                 |
| `jsonFetcher(url, init?)`                                      | Default `fetcher`: GET + JSON parse, forwards the abort signal.                                                                                                                                                                                                        |
| `createSyncCollection({ url, collection, ... })`               | Live diff-driven collection store with optimistic `mutate`.                                                                                                                                                                                                            |
| `createSyncClient({ url, socketTicket? })`                     | One socket, many collections (`client.collection(...)`). Fetches a fresh one-time ticket for every connection/reconnect when configured, before sending subscriptions. Applies a multi-collection mutation's diffs as one **consistent frame**.                        |
| `createPresence({ url, room, state })`                         | Join a presence room: see who's online / typing (`get` + `subscribe`) and publish your own state (`set`).                                                                                                                                                              |
| `createCollaborativeText({ session, url, collection, id, field: "body", onStorageError })` | Open a protected child session with openDocumentSession first. See [migration](docs/documents-49.md). |
| `localStorageMutationStorage(key)`                             | `localStorage`-backed offline write queue for `createSyncCollection`.                                                                                                                                                                                                  |
| `localStorageCollectionCache(key)`                             | `localStorage`-backed local-first read cache: confirmed rows survive a reload, resume from the cached version.                                                                                                                                                         |
| `indexedDbCollectionCache({ key, ... })`                       | IndexedDB-backed local-first read cache — durable, large-capacity. Same resume semantics, async storage.                                                                                                                                                               |
| `createMemorySyncLocalStore()`                                 | Reference implementation of the next-generation transactional local store: principal namespaces, installation identity, confirmed rows/cursors, and a serializable operation outbox commit atomically.                                                                 |
| `createIndexedDbSyncLocalStore()`                              | Browser/PWA implementation of the same transaction contract. Multi-collection frames, confirmed cursors, installation identity, operation outbox, and generated schema migrations commit atomically in IndexedDB.                                                      |
| `runHeadlessSync()`                                            | One bounded HTTP push/pull transaction for a worker or native runner. It can discover persisted `id`-keyed collection descriptors automatically and refuses redirects.                                                                                                 |
| `ensureSyncInstallationId(store, namespace)`                   | Atomically creates or returns the stable installation identity used by `createSyncOperationId`.                                                                                                                                                                        |
| `inspectSyncRuntime()`                                         | Aggregate redacted queue, conflict, dead-letter, and last-success diagnostics across every live multiplexed client. Mutation arguments and rejection details are excluded.                                                                                             |
| `retry/discard/rebaseSyncRuntimeDeadLetter()`                  | Framework-neutral remediation controls. Retry preserves an unchanged intent ID; rebase creates a new traceable intent because its arguments changed.                                                                                                                   |

The multiplexed client has an additive durable profile. The namespace must come
from trusted Auth state and must change when the active account or tenant changes.
Serializable optimistic operations survive reload/process death; the historical
callback form remains available but is intentionally process-local.

```ts
const client = createSyncClient({
	url: 'wss://app.example/sync/ws',
	durable: {
		store: createIndexedDbSyncLocalStore(),
		namespace: principal.cachePartition
	}
});

const orders = client.collection<Order>({ collection: 'orders' });
await orders.mutate({
	name: 'orders:create',
	args: { total: 42 },
	optimisticOperations: [
		{ type: 'insert', row: { id: temporaryId, total: 42 } }
	]
});
```

The server must configure `createSyncEngine({ durableMutations })`; durable
clients reject acknowledgments that do not echo the exact operation ID. Database
writes and receipt results share the adapter transaction. HTTP/email/payment
effects must still be handed to a transactional outbox rather than performed
directly in a replayable mutation.

Installed data upgrades use a logical schema plan, independent of IndexedDB's
physical database version. AbsoluteJS can generate this plan; direct users can
supply the same contract explicitly. Every step runs across all principal
partitions in one transaction. Returning `null` deletes a record, returning a
record replaces it, and returning `undefined` preserves it. Migration transforms
must be synchronous so mobile operating-system suspension cannot split a step.

```ts
const store = createIndexedDbSyncLocalStore({
	storageSchema: {
		version: 2,
		migrations: [
			{
				toVersion: 2,
				migrateCollection(record) {
					return {
						...record,
						rows: record.rows.map((row) => ({
							...(row as object),
							archived: false
						}))
					};
				}
			}
		]
	}
});
```

AbsoluteJS-generated plans use a component bundle so the application and every
Sync pack advance independently. Pack metadata uses JSON-safe migration
operations, allowing the identical plan to cross a service-worker boundary and
run in native SQLite without evaluating package code:

```ts
const storageSchema = {
	components: [
		{ id: '@absolutejs/app', version: 1 },
		{
			id: '@example/sync-pack-tasks',
			version: 2,
			migrations: [
				{
					toVersion: 2,
					operations: [
						{
							type: 'set-default',
							collection: 'tasks',
							field: 'archived',
							value: false
						}
					]
				}
			]
		}
	]
} satisfies SyncLocalStoreSchemaBundle;
```

The adapter stores component versions separately. Removing a pack retains its
ledger as orphaned metadata, so reinstalling it cannot accidentally replay an
old migration against already-upgraded data.

Component metadata can also declare `localData` rules for exact collection or
mutation names and deterministic `*` globs. Rules cover sensitivity, durable or
memory-only persistence, whole-projection expiry, eviction priority, and a
per-principal logical byte ceiling. Private/secret data is rejected unless it
requires a protection provider or remains memory-only. A protected collection
or mutation may declare `onProtectionUnavailable: 'memory-only'` so the same
pack is encrypted and durable on native while a browser without an audited key
provider keeps only the live in-memory view or online-only mutation.

Quota enforcement never truncates a collection into a misleading partial
result. It evicts complete cached projections in disposable/normal/critical
order, oldest first, and never evicts pending mutations. If the outbox alone
exceeds the ceiling, the transaction fails with `QUOTA_EXCEEDED` and rolls back.
`createIndexedDbSyncLocalStore({ protection })` accepts a prepared synchronous
record codec; without one, encryption-required persistence fails closed.

Mutation rules can also declare a JSON-safe conflict strategy. `manual` is the
default and retains a dead letter. `server-wins` rolls back local optimism and
accepts the confirmed server view. `client-wins` retries the unchanged intent
under the same operation ID, with one automatic attempt by default and an
explicit `maxAttempts` ceiling. A failed server transaction stores no receipt,
so preserving that ID is the exactly-once-safe retry. Changing arguments is a
new intent: use `client.rebaseDeadLetter(operationId, nextArgs)` (or the runtime
helper), which atomically replaces the dead letter and records
`supersedesOperationId`.

```ts
const storageSchema: SyncLocalStoreSchemaBundle = {
	components: [
		{
			id: '@example/sync-pack-favorites',
			version: 1,
			localData: {
				mutations: [
					{
						match: 'favorites:*',
						conflict: {
							strategy: 'client-wins',
							maxAttempts: 1
						}
					}
				]
			}
		}
	]
};
```

The strategy is captured with each queued record so foreground WebSocket,
service-worker HTTP, and native background runners apply the same bounded
decision even after an application update. Runtime inspection exposes only
operation identity, mutation name, timestamps, attempt counts, and public
rejection code/message; it never exposes mutation arguments or rejection
details by default.

### Framework bindings — `@absolutejs/sync/{react,vue,svelte,angular}`

Idiomatic wrappers over `createSyncCollection`, one per framework, so a live
collection is one call. Each returns the same `{ data, status, error, mutate }`
and is SSR-safe (the socket opens on the client only). Each also ships a
**collaborative-text** binding over `createCollaborativeText` — a CRDT shared text
field in one call (`text`/`setText`/`status`).

| Subpath    | Collection                               | Collaborative text                              |
| ---------- | ---------------------------------------- | ----------------------------------------------- |
| `/react`   | `useSyncCollection(options)`             | `useCollaborativeText(options)`                 |
| `/vue`     | `useSyncCollection(options)`             | `useCollaborativeText(options)`                 |
| `/svelte`  | `createSyncCollectionStore(options)`     | `createCollaborativeTextStore(options)`         |
| `/angular` | `SyncCollectionService.connect(options)` | `SyncCollectionService.collaborativeText(opts)` |

```tsx
// React
import { useSyncCollection } from '@absolutejs/sync/react';

const { data, status, mutate } = useSyncCollection<Order>({
	url: 'ws://localhost:3000/sync/ws',
	collection: 'orders',
	params: { userId }
});

mutate({
	name: 'createOrder',
	args: { total: 42 },
	optimistic: (draft) => draft.set({ id: tempId, total: 42 } as Order)
});
```

### `@absolutejs/sync/engine`

| Export                                                                                   | What it is                                                                                                                                                                                                                                                                                                                                      |
| ---------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `createSyncEngine()`                                                                     | Registry + view syncer: `register`, `subscribe`, `applyChange`, `connectSource`, `registerMutation`, `registerWriter`, `runMutation`.                                                                                                                                                                                                           |
| `createSyncEngine({ durableMutations })`                                                 | Server-owned replay safety: derive the receipt scope from authenticated context and atomically commit an operation receipt with table writes. A repeated `operationId` returns the stored result without re-running the handler. External effects still belong in a transactional outbox.                                                       |
| `defineCollection({ name, hydrate, key?, match?, authorize?, tables? })`                 | Define a syncable collection.                                                                                                                                                                                                                                                                                                                   |
| `defineMutation({ name, handler, authorize? })`                                          | Define a server mutation. Its `handler` gets `actions.insert/update/delete` (write through a registered `TableWriter` → persists + emits in one step) plus `actions.change` (escape hatch). Changes commit atomically.                                                                                                                          |
| `registerWriter(table, { insert, update, delete })`                                      | Teach the engine how to persist a table (any ORM), so writes auto-emit — you can't write without going live.                                                                                                                                                                                                                                    |
| `createAggregate({ key, groupBy?, value? })`                                             | Incremental count/sum/avg/min/max by group.                                                                                                                                                                                                                                                                                                     |
| `createMaterializedView({ key, match, equals? })`                                        | The predicate-matching IVM primitive (`apply`/`reset` → diffs).                                                                                                                                                                                                                                                                                 |
| `createPollingChangeSource({ checkpoint, poll, intervalMs?, onProcessed? })`              | DB-agnostic CDC `ChangeSource` that tails a changelog (outbox) table.                                                                                                                                                                                                                                                                           |
| `engine.connectCluster(bus)` + `createInMemoryClusterBus()`                              | Horizontal scale: fan changes across server instances over a `ClusterBus` (BYO Redis/Postgres; in-memory bus for dev).                                                                                                                                                                                                                          |
| `createPresenceHub()` + `syncSocket({ engine, presence })`                               | Ephemeral room-scoped presence (online / typing / cursors) over the same socket — not persisted, auto-cleaned on disconnect.                                                                                                                                                                                                                    |
| `query(source).filter().map().join().leftJoin().groupBy().orderBy()`                     | Declarative incremental query builder (the operator graph).                                                                                                                                                                                                                                                                                     |
| `defineGraphCollection({ name, query, key, authorize? })`                                | Run a `query` as a live collection.                                                                                                                                                                                                                                                                                                             |
| `defineReactiveQuery({ name, run, key })` + `registerReactive` / `registerReader`        | Read-set-tracked query: `run(ctx)` reads via `ctx.db` (`all`/`get`/`where`) and re-runs only when the rows/ranges it read change — no `match`, no manual emit.                                                                                                                                                                                  |
| `definePermissions({ [table]: { read?, insert?, update?, delete?, write? } })`           | Declarative row-level access control. Pass as `createSyncEngine({ permissions })` or `registerPermissions(table, rules)`. Read rules filter every row emitted; write rules gate `actions.insert/update/delete`.                                                                                                                                 |
| `defineSchema({ [table]: { fields, version?, migrate? } })` + `field` kit                | Declarative row schema. Pass as `createSyncEngine({ schemas })` or `registerSchema(table, schema)`. Writes are validated (bad write → `SchemaError`); `migrate` lazily upcasts rows on read (no DB migration needed).                                                                                                                           |
| `registerDocument(options)` | [Managed text](docs/documents-49.md) with session checks and transaction-bound merging. Legacy registerCrdt requires syntheticCollaboration. |
| `defineSearchCollection({ name, table, index, source, key, limit? })` + `registerSearch` | Live search collection: the subscription's `params` are the query (string/vector), the ranked top-K stream back as a normal collection, re-ranked as rows change. Each row carries its score under `_score`.                                                                                                                                    |
| `createTextIndex({ key, fields, tokenize?, stopwords?, k1?, b? })`                       | Incremental BM25 full-text index (keyword search). Implements `SearchIndex`; usable standalone or inside a search collection.                                                                                                                                                                                                                   |
| `createVectorIndex({ key, embedding, metric? })`                                         | Incremental vector index (cosine/dot/euclidean exact k-NN) for semantic search — pairs with `@absolutejs/ai` / `@absolutejs/rag` for RAG retrieval on your own data.                                                                                                                                                                            |
| `defineSchedule({ name, pattern, run })` + `registerSchedule` / `runSchedule`            | Scheduled function: `run({ db, actions })` fires on a cron `pattern`; its writes go live through the change feed. Wire triggers with the `scheduled` plugin (or call `runSchedule(name)` on demand).                                                                                                                                            |
| `engine.replayTo({ at, tables? })` _(1.22)_                                              | Walk the bounded change log forward to a target timestamp and return `{ asOfVersion, asOfAt, rows, truncated }`. Forensic incident response ("what did the tenant see at 14:32?") + restore-from-time ("revert to 2 hours ago"). `truncated: true` when the log doesn't extend back to `at` — widen `changeLogRetainMs` for forensic use cases. |
| `engine.fence({ reason })` _(1.24)_                                                      | Pause new mutations on the engine — the source half of tenant migration. `runMutation` rejects with `EngineFencedError`; subscribe / hydrate / streamChanges stay open. Multiple fences compose; every handle must `lift()` before the engine unfences. `lift()` is idempotent.                                                                 |
| `engine.exportSnapshot({ tables?, ctx? })` _(1.24)_                                      | Walk every registered reader's `all(ctx)` and return a portable `EngineSnapshot { sourceInstanceId, version, exportedAt, tables }`. Detached from `ChangeLogSnapshot` — snapshots carry live state, not history.                                                                                                                                |
| `engine.importSnapshot(snapshot, { tables?, onProgress?, ctx? })` _(1.24)_               | Bulk-load an `EngineSnapshot` on the target via each table's registered writer. Returns `{ tablesImported, rowsImported, perTable, skipped }`. Tables in the snapshot without a writer on the target surface in `skipped` so misconfigured targets don't silently drop rows.                                                                    |

### `@absolutejs/sync/crdt`

For live editors use the [managed document guide](docs/documents-49.md). Pure CRDT primitives are also available independently.

| Export                                       | What it is                                                                                                                                                                                                                                                                                                                                                                                          |
| -------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `counter`                                    | PN-counter: `create/value/increment/decrement/merge`. Concurrent increments and decrements across replicas all survive.                                                                                                                                                                                                                                                                             |
| `lww`                                        | Last-write-wins register: `create/set/merge`. The latest timestamp wins (replica id breaks ties) — for "just take the newest value" fields.                                                                                                                                                                                                                                                         |
| `orSet`                                      | Observed-remove set: `create/add/remove/has/values/merge`. Concurrent add/remove resolves **add-wins** (each add gets a unique tag; remove retracts only observed tags) — for collaborative tags/labels/memberships.                                                                                                                                                                                |
| `lwwMap`                                     | Last-write-wins map: `create/set/get/delete/has/keys/entries/merge`. Each key is an independent LWW register; `delete` is a tombstone that can lose to a later concurrent `set` — for collaborative key→value records.                                                                                                                                                                              |
| `createList(replica, initial?)`              | Ordered list CRDT (the RGA over arbitrary items): `list/insert/delete/merge/state/takeDelta` (+ `listOf`/`mergeListState`). Concurrent inserts/deletes at any position merge and converge — for collaborative reorderable lists.                                                                                                                                                                    |
| `createTextCrdt(replica, initial?)`          | Collaborative text (an RGA sequence CRDT): `text/insert/delete/setText/merge/state` + `takeDelta` + `anchorAt`/`indexOfAnchor`. `takeDelta()` returns just this client's new ops (delta-state) so uploads are O(edit), not O(doc); `anchorAt`/`indexOfAnchor` give a caret a stable element-id anchor for collaborative cursors that survive concurrent edits. Concurrent edits merge and converge. |
| `textOf(state)` / `mergeTextState(a, b)`     | Pure helpers for the text state — use them server-side (e.g. a merge-on-write mutation) with no live instance.                                                                                                                                                                                                                                                                                      |
| `compact(state)` / `tombstoneCount(state)` | Local compaction retains retired IDs. Use reviewed generation transitions in live documents. |
| `CrdtText<State>` / `TextCrdtAdapter<State>` | The pluggable collaborative-text contract. `rgaText` is the first-party (zero-dep) backend; swap in an adapter from the `sync-adapters` repo (e.g. `@absolutejs/sync-yjs`, which wraps the Yjs staple) behind the same call sites.                                                                                                                                                                  |

## CDC migration in 4.11

**Breaking within 4.x.** Stop old writers, replicas and consumers. Inventory old trigger names and disable the old triggers offline. Preserve outstanding rows for independent review. A notification, an auto-increment watermark or a binlog row does not prove a complete commit. Verify a consistent baseline with writers stopped. Use new stream identities where history is uncertain. Keep old queues quarantined until reconciled.

### Exact replay for controlled writers

Apply the journal migration from the corresponding database subpath. MySQL and SQLite migrations return arrays. Execute each complete statement separately, including trigger bodies. PostgreSQL accepts a SQL script.

| Database | Journal migration | Factory | Refetch migration |
| --- | --- | --- | --- |
| PostgreSQL | postgresChangeJournalMigration | createPostgresChangeJournal | postgresTableRevisionsMigration |
| MySQL | mysqlChangeJournalMigration | createMysqlChangeJournal | mysqlTableRevisionsMigration |
| SQLite | sqliteChangeJournalMigration | createSqliteChangeJournal | sqliteTableRevisionsMigration |

Use a dedicated tenant journal with authenticated encryption and a host transaction adapter. Its query method accepts a transaction, SQL and parameters and returns rows. MySQL and SQLite use positional question marks. Use InnoDB, strict SQL mode and a single connection per transaction. Serialize use of a dedicated SQLite writer and explicitly await the callback before committing with BEGIN IMMEDIATE. Never wrap an asynchronous callback in a synchronous transaction helper. Roll back on every error.

```ts
const capture = createTransactionalCdc({
  journal, schemaRevision, verifySchema, keys: { items: ['id'] }
})
await db.transaction(async tx => {
  const writes = await updateAndReturnImages(tx)
  await capture(tx, writes, invalidatedSessionKeys)
})
engine.wakeJournal()
```

Supply one complete array of trusted table, before and after images in commit order. Omit before for inserts and after for deletes. Use JSON-safe projections and string or safe integer key fields. Key changes produce deletion and insertion in that batch. Verify the actual schema under the transaction's migration lock. Bind the consumer configuration to the reviewed schema revision. Avoid double recording writes already captured by managed engine actions.

### Refetch for other writers

Install revision triggers on each watched table. PostgreSQL covers TRUNCATE. MySQL TRUNCATE and operations that bypass row triggers require an offline maintenance barrier and verified resync. Use DELETE for live removal. SQLite DELETE and ordinary MySQL row writes update the revision inside the source transaction. Keep the registry protected against independent resets. Check installed trigger definitions, watched columns and key definitions as part of each trusted schema read. Block incompatible migrations until review.

```ts
const revisions = createTableRevisionSource({
  scope: {tenant, source: replicaFeedId, target: journal.stream,
          account, configuration: schemaRevision},
  tables: ['items'], read, listen, store, authorize, verifyReview
})
await revisions.review({action: 'adopt', accepted: verifiedSnapshot,
  expected: 0, workersStopped: true, actor, evidence})
const engine = createSyncEngine({
  journal, revisions, journalTenant, journalPollMs: 1000,
  sessionKey, authorizeSession, durableMutations
})
await engine.connectCluster(bus)
```

Import these helpers from @absolutejs/sync/engine. Each replica needs a stable unique checkpoint identity and a protected durable store. Adopt once offline. Return a complete consistent snapshot from read with schemaRevision and rows containing table and unsigned decimal revision strings. Resolve the revision from actual database metadata and the approved migration record. Optional listen receives the channel, wake and degraded callbacks. Wake on reconnect and report listener loss. Monitor revisions.state() separately from the cluster probe. Bounded polling continues if listening fails. A missed wake only delays the next authorized refetch. Revisions coalesce changes and carry no row history.

On a blocked scan stop writers and replicas. Inspect the protected checkpoint. Verify the entire new baseline independently. Use review with actor, evidence, workersStopped, accepted snapshot and expected checkpoint revision. Use exclude with the exact pending attempt for an invalid scan, confirm after independently rebuilding an interrupted refresh, or resync with no pending attempt. Change the stream identity and adopt a fresh baseline for incompatible history. Never silently reset counters. Register each collection's dependencies and enforce current access on every authoritative read.

### HTTP subscribers

Mount createCdcHandler({resolve, recheck, intervalMs}) on a dedicated HTTPS route. Authenticate and verify origin, CSRF and operation in resolve(request, operation). Return only the caller's bound journal consumer with verified whole-stream access. Recheck the same binding in recheck(request, feed, operation). GET sends only SSE wake events and heartbeat comments. Reconnect without a cursor. POST with X-Sync-Operation set to claim returns one whole batch plus its attempt or 204. Commit the batch before POST with X-Sync-Operation set to ack and the exact X-Sync-Attempt and X-Sync-Sequence headers. A lost claim stays pending for review. Acknowledge the same attempt again after a lost response. A 403 may mean authorization or a blocked claim. Do not automatically repeat effects.

Removed postgresChangeSource, postgresNotifyTrigger, parseNotification, mysqlBinlogChangeSource, normalizeBinlogEvent, mysqlChangelogSchema and sqliteChangelogSchema. The old syncCdc SSE row route requires synthetic mode in offline fixtures. Replace listener-only reconciliation and engine.connectSource for table revisions with the revisions engine option. Standalone polling remains available for host-managed ordered input.

### `@absolutejs/sync/drizzle` and `@absolutejs/sync/prisma`

| Export                                                                | What it is                                                  |
| --------------------------------------------------------------------- | ----------------------------------------------------------- |
| `deriveReadTopics(table\|model, where?, options?)`                    | Topics a read depends on (`{ topics, rowLevel }`).          |
| `publishChange(hub, table\|model, { keys?, op? })`                    | Publish the table topic + a row topic per key.              |
| `publishRows(hub, table\|model, rows, { keyField?/keyColumn?, op? })` | Publish topics for returned/created records.                |
| `publishWhere(hub, table\|model, where, { ..., op? })`                | Publish topics for an update/delete filter.                 |
| `tableTopic` / `keyTopic`                                             | The shared topic vocabulary both sides speak.               |
| `prismaCollection({ name, where, find, ... })` (prisma)               | A sync-engine collection; one `where` → hydrate + matcher.  |
| `matchesWhere(where, row)` (prisma)                                   | Evaluate a Prisma `where` against a row (the matcher).      |
| `drizzleCollection({ name, table, where, find, ... })` (drizzle)      | Same one-`where`→hydrate+matcher, for Drizzle.              |
| `matchesDrizzleWhere(table, where, row)` (drizzle)                    | Evaluate a Drizzle SQL `where` against a row (the matcher). |

## Benchmarks

Run `bun run bench/run.ts`. Highlights (Bun 1.3, full results + methodology in
[`docs/benchmarks.md`](./docs/benchmarks.md)):

- **Delta uploads scale flat.** One keystroke on a 10,000-char doc: a full-state
  upload is ~877 KB; the delta is ~105 bytes — an **8,350×** reduction (and ~84×
  even at 100 chars). The server keeps full state, so late joiners still hydrate
  in one shot.
- **~50,000 mutations/sec** (write + emit) locally; diff fan-out is linear in
  subscriber count.
- **Tombstone compaction** halves a delete-heavy document's stored state.

`docs/benchmarks.md` also has an architectural comparison with Convex and Zero —
the short version: live queries, optimistic writes, and conflict-free editing
**without adopting a new backend** (it rides your own DB/ORM/server).

### Transactional Postgres receipts and table revisions

`@absolutejs/sync/postgres` exports `createPostgresMutationRunner` and
`postgresMutationReceiptsMigration`. Run the migration once, then pass a database
`transaction(run)` and parameterized `query(tx, sql, params)` implementation. The
runner serializes each principal/operation pair with a transaction advisory lock,
checks a canonical JSON argument fingerprint and commits the result receipt in
**the same transaction** as the callback's business writes. Wire it to
`durableMutations.run`; derive `durableMutations.scope` from the authenticated
principal. Arguments and results must be JSON values (an undefined result is also
supported); serialize dates explicitly. Retain receipts for the full possible
client replay horizon. Authorization must still be checked on every invocation.

See [CDC migration](#cdc-migration-in-411) for verified table revisions.

### Server reactions without timers

`createPostgresSignalReaction({ channel, listen, claim, run, onFailure?, batch?,
onError? })` runs server work because something happened — a webhook, a write —
never on a schedule. Write the pending work durably in the same transaction as
its cause (e.g. a row with `state = 'pending'`) and `NOTIFY channel`. The
reaction wakes on the notification, claims work with `claim(limit)` (hand each
piece to one process: `FOR UPDATE SKIP LOCKED`), runs it and claims again until
nothing is left. `listen` must also wake on every (re)connect, which is how work
that arrived while a process was down or disconnected runs as soon as it listens
again. Delivery is at-least-once, so `run` must be idempotent and record its own
completion; a failure goes to `onFailure` (record the attempt, release or give
up) and waits for the next signal instead of spinning. Connect it like any
source, `engine.connectSource(reaction)`; the writes `run` makes reach
subscribers through the revision triggers. External effects that must happen
exactly once (an email, a payment) belong in such a pending row with the
provider's idempotency key, not in a fire-and-forget call.

```ts
const costRuns = createPostgresSignalReaction({
	channel: 'ci_runs',
	listen: (channel, wake) => listenerSql.listen(channel, wake, wake),
	claim: (limit) => sql`UPDATE ci_runs SET state = 'claimed'
		WHERE id IN (SELECT id FROM ci_runs WHERE state = 'pending'
		ORDER BY id LIMIT ${limit} FOR UPDATE SKIP LOCKED) RETURNING *`,
	run: async (run) => {
		const jobs = await github.jobs(run.repo, run.run_id);
		await sql`UPDATE ci_runs SET cost = ${cost(jobs)}, state = 'done' WHERE id = ${run.id}`;
	},
	onFailure: (run) =>
		sql`UPDATE ci_runs SET state = 'pending', attempts = attempts + 1 WHERE id = ${run.id}`
});
engine.connectSource(costRuns);
```

PostgreSQL revision feeds accept both `tasks` and schema-qualified names such as
`management_assistant_runtime.runs`. Use the same exact name in collection
`tables` dependencies. Existing unqualified names keep their revision keys;
when qualifying an existing dependency, update its migration and subscription
together. Do not list both `tasks` and `public.tasks` for the same table.

## Check configuration

Run `absolute doctor --sync --production` or
`bunx @absolutejs/doctor --sync --production` with Doctor 0.17.
Sync 4.10 requires the [transactional journal migration](#transactional-clusters-in-410) before connecting a live bus. The in-memory cluster bus connects engines in one process. For multiple
processes, connect each engine to the same Redis or PostgreSQL cluster
channel. Use a distinct, stable instanceId per engine for diagnostics. Doctor checks direct engine calls and the optional
platform clusterBus. A push-only platform runtime cannot join a cluster.

Pass adapter values such as `rgaText` and `yjsText` directly to
`engine.registerDocument({ ...policy, collection: "docs", adapter: rgaText })`. Doctor checks declared
contracts without running the application or contacting a transport.

### Checking delivery across live replicas

On a trusted shared channel set `respondToClusterProbes: true` in the engine
options for each participating replica. Use distinct stable instance IDs.
Replies are disabled by default. From a private operator task on engine A,
after connecting the bus, supply the expected IDs from deployment inventory.

```ts
const report = await engine.probeCluster({expectedPeers: ["B", "C"], timeoutMs: 2000})
await Bun.write("sync-report.json", JSON.stringify(report))
```

Run `absolute doctor --sync --evidence sync-report.json` within one minute
using Doctor 0.18. The report contains counts only. Doctor expects one remote
JavaScript runtime per peer. Engines sharing a runtime trigger a warning.
Repeat from each origin for full coverage. The probe sends one empty batch
and waits the whole window for replies, including duplicate identities.
No application rows are changed. Transports must preserve the probe field.
A missing reply may indicate a disabled responder, an older version, a
partition or a timeout. A completed window alone does not mean all peers replied.
This measures bus round trips, not database commits or client subscriptions.
Runtime markers do not identify physical machines. Reports are unsigned
operational snapshots, so only accept them from trusted operators.

### Verifying a committed row reaches clients

Use `probeSyncDelivery` from `@absolutejs/sync/engine` in a private operator
task with a dedicated, access-controlled collection. This test writes one
real synthetic row and deletes it. Never point it at business records.
Run only with trusted socket URLs. The example assumes an existing
`sync_canaries` collection and registered insert and delete mutations.
The reader uses an independent database connection outside the mutation transaction.

```ts
const report = await probeSyncDelivery({
  collection: "sync_canaries",
  targets: [{ url: replicaB }, { url: replicaC }],
  write: id => engine.runMutation("insertCanary", { id }, operator),
  read: async id =>
    (await reader`select id from sync_canaries where id = ${id}`)[0] ?? null,
  remove: id => engine.runMutation("deleteCanary", { id }, operator),
})
await Bun.write("delivery.json", JSON.stringify(report))
```

Run `absolute doctor --sync --evidence delivery.json` with Doctor 0.19
within one minute. Check for a complete run, independent commit visibility,
delivery to every client and verified removal. Each target opens a fresh
Sync collection without cache, optimistic edits or reconnect. Supply the same
serializer and authentication as your application. The probe requires no
replica responders or engine inventory. It verifies the supplied routes,
which may reach the same backend behind a load balancer. Use a separate
cluster probe for identity checks. Neither check proves rendering on user devices.

Use an idempotent remove, honor the AbortSignal passed to each callback and
expire stale canaries in the database. The main window defaults to five seconds,
with up to five additional seconds for cleanup. After an ambiguous write the
probe waits for settlement before removing the row. A late write can trigger a
late cleanup attempt. Treat unverified cleanup as a failure. The report contains
no row IDs, connection URLs or exception text.

### Health checks for status pages

`@absolutejs/sync/health` gives [`@absolutejs/health`](https://www.npmjs.com/package/@absolutejs/health)
described checks for the engine. A status page reads them from
`/readyz/describe` and watches each one.

```ts
import { createHealthChecker, healthPlugin } from "@absolutejs/health"
import { createSyncHealthChecks } from "@absolutejs/sync/health"

app.use(
  healthPlugin(
    createHealthChecker({
      checks: [...createSyncHealthChecks(engine, { group: "App" })],
    }),
  ),
)
```

| Check | Seen by | Fails when |
| --- | --- | --- |
| `sync_feed` | public, "Live updates" | a change source dropped its connection, or its heartbeat did not come back |
| `sync_writes` | team | 25% of writes failed in the last 5 minutes (warns at 5%) |
| `sync_fence` | team | a migration fence held writes for 10 minutes (warns at once) |
| `sync_write_queue` | team | waiting writes reach 90% of `mutationQueueLimit` (warns at 50%) |
| `sync_resume_window` | team | warns when the change log holds less than a minute |
| `sync_subscriptions` | team | warns when a tenant holds 90% of `subscriptionLimit` |
| `sync_schedules` | team | every recent scheduled run failed (warns on any failure) |
| `sync_delivery` | public, opt in | a committed canary row did not reach every client |
| `sync_cluster` | team, opt in | an expected peer did not answer on the bus |
| `sync_bus` | team | publishing to the cluster bus fails; with `sync-bus-pg` or `sync-bus-redis`, also subscribing, the listener's self-probe, or received messages |
| `sync_refetch` | team | a saved change can't be re-read for the people watching it |
| `sync_source_reads` | team | a change source (Pub/Sub, a revisions table) fails to read |
| `sync_pack_stores` | team | a pack store, the reaction claim or a write-behind persist fails |
| `sync_pack_delivery` | team | a pack's sends fail (digest emails, mention alerts) |
| `sync_crdt` | team | a stored collaborative document can't be merged on write (the engine records each `registerCrdt` field as `table.field`) |

A quiet feed is healthy. `sync_feed` never reads silence as an outage:
each source proves it still delivers with a heartbeat through the same path
(a NOTIFY heard on LISTEN, a poll that completed) and heartbeats are never
emitted as changes. Monitor revisions.state() for journal-backed feeds. Probes run at most
every 30 seconds and the answer is reused in between. A check that cannot
know yet passes for the first two minutes after start and reports what it
would have said.

`sync_delivery` writes a real synthetic row, as `probeSyncDelivery` above.
Pass the same options plus `everyMs` (default five minutes) only for a
dedicated canary collection. `sync_cluster` takes `expectedPeers()` and
needs `respondToClusterProbes` on each peer.

Every threshold is an option: `writes`, `fenceFailAfterMs`,
`resumeWindowMs`, `windowMs`, `probeEveryMs`, `probeTimeoutMs`, `graceMs`.

The last six checks read the Sync health log. The engine, adapters and packs
record each call to a dependency there, keyed by part (`publish`,
`digest.send`, `mutation:addTodo`), and each part is judged by itself.
Refused credentials or missing tables fail at once. Any other failure fails
after three in a row, or when half of at least five calls in the last 15
minutes failed, and warns on any failure. Change these with
`log: { windowMs, failAfter, exclude, describe }`.

A package that knows what kind of failure an error is says so with
`syncFailure(kind, message, { cause })`. Packages and apps can record their own
calls with `recordSyncCall`, `watchSyncCalls` and `recordSyncProblem`, all from
`@absolutejs/sync/health`. `watchSyncStore(series, name, store)` records a
pack-shaped store in one call: its own methods and the `reader` and `writer` it
hands the engine, as `name.getById`, `name.reader.all`, `name.writer.insert`.
Only names and kinds are kept, never a row or an error message. The public `sync_feed` message says only what kind of failure
it is, because a driver's message can name a host or user.

A change that is saved but can't be sent to subscribers (a re-read that hits
an outage) is recorded under `sync_refetch` and never retries the mutation.
Retrying would write it twice.

## License

Business Source License 1.1. Production use is free except offering it as a competing hosted reactive sync engine, realtime database, or live-collaboration backend (such as Convex, Liveblocks, Zero, Replicache, ElectricSQL, RxDB Cloud, or PowerSync); see the Additional Use Grant in [LICENSE](./LICENSE). Converts to Apache 2.0 on May 29, 2030.

## Managed scheduling in 4.5.1

Use `createManagedSyncTask({engine,tenant,id,configuration,run,lookup})` from
`@absolutejs/sync/engine` as the task for Queue 0.14.1 createManagedScheduler.
The interface is structural. Supply a tenant-bound engine with transactional
writers. Handlers receive db, actions and occurrence. Bind external effects and
lookup evidence to the exact occurrence key, await occurrence.authorize before
effects and honor occurrence.signal. Queue owns retries and recovery.

Stop local triggers, verify previous work and provision a reviewed baseline in
Queue before enabling a managed task. Managed tasks stay out of the local cron
registry. The local scheduled plugin and manual runSchedule prevent overlap only
within one engine. A handler that throws before returning still requires
idempotency for opt-in local retries. A lost acknowledgement after return stops
the local retry loop. Rebuild the plugin when replacing registered definitions.

PostgreSQL checkpoint audit writes now explicitly bind JSON as text before
conversion. Inspect historical decision values with jsonb_typeof and preserve
the original audit rows. Review any string-encoded decisions offline before
using them as evidence.

### Migrating reactive queries to 4.6.0

This release deliberately changes behavior within 4.x. Use plain JSON query parameters or omit them. Replace class instances, sparse arrays, undefined fields and implicit context-based caching. Return detached, structured-cloneable row data without shared memory. Query bodies must be read-only because initial reads can repeat up to four times on concurrent writes. A busy subscription can fail setup and require a new subscription.

Each subscription runs privately by default. Provide live `authorize(params, ctx)` for restricted queries. An omitted authorization rule means the query is public. To bind a subscription to a permission revision, supply `accessScope(params, ctx)` returning a trusted `{scope, permissionRevision}` with nonempty strings. Add `share: true` only when those fields and the exact parameters determine all reads and results, including tenant, workspace, user, filters and row rules. Never copy this assertion from a client. Shared ranges use table invalidation. Cache hits require the current engine version.

Call `engine.invalidateReactivePermissions(collection)` on permission changes on every serving instance. Omit the name to end all reactive subscriptions. This also invalidates in-flight setup and shared cache entries. Checks run at setup, on affected updates and while idle every 30 seconds by default. Configure `reactiveRecheckMs` from 10 through 60000 ms. Each authorization check times out after the shorter of five seconds and that interval. A denial, changed binding, failed check or failed rerun clears and ends the subscription. Direct clients receive removals and can use `onReactiveEnd`. Socket clients get an empty snapshot and an error. Clear any external caches and subscribe afresh after verification. Use scoped readers and publish all committed changes to the engine.

### Offline and mobile cutover for 4.7.0

This is an intentional breaking change in 4.x. Upgrade the server first on a separate managed endpoint. Keep older clients pinned until their call sites and background workers are migrated. AbsoluteJS beta.607 added managed mobile generators. Older namespace-only clients require migration.

1. Stop all former app versions, service workers and native senders. Disable old delivery routes. Back up the local database under host protection. Inventory **every** former namespace using the previous schema and policy so no pending record is hidden by a migration or retention rule.
2. Open each old store with protection enabled. Call `quarantineSyncNamespace({store, namespace, review:{operator, reason, evidence, stopped:true}})` offline. It clears snapshots, seals pending writes as held dead letters and marks the namespace closed. Verify the inventory before removing backups. Never mount historical data under a fresh identity.
3. Derive `syncSessionKey(identity)` independently from current authenticated state for both `createSyncEngine({sessionKey, durableMutations:{scope:sessionKey,run}})` callbacks. Reject expired or revoked server sessions. Use an atomic durable receipt runner and protect reads with live collection rules. Managed HTTP uses protocol 2. Managed socket frames require a session binding. Serve only over authenticated HTTPS and WSS. A session key identifies a scope and grants no authority by itself.
4. Mint a unique session ID and namespace per login and permission revision. Use non-secret opaque tenant, actor, account, permissionRevision and sessionId strings. These identifiers appear in metadata and transport frames. Use protected IndexedDB or SQLite, with a prepared host codec and transaction-level protectedPersistence confirmation for custom backends. Memory stores and legacy cache or storage callbacks are restricted to synthetic fixtures.
5. Use a short host-approved offline lease. The hard ceiling is 24 hours from opening. Check the original expiry against trusted evidence, including after clock changes. The verify callback validates the read lease and checks live permission for connect, enqueue, dispatch and commit. Return true only for the exact operation. Supply a cryptographically random createId on platforms without crypto.randomUUID.

```ts
const session = await openSyncSession({
  store, namespace, identity, signal, readUntil, verify,
  retry: 'durable-receipts'
})
const durable = { session, store: session.store, namespace }
const client = createSyncClient({url, durable, socketTicket})
// Background workers open the same verified session independently.
await runHeadlessSync({...durable, endpoint, headers})
```

In 4.7.2, return `'unavailable'` from `verify` only for a confirmed temporary policy outage. The foreground client pauses on connection or incoming frame checks and retries permission with reconnect backoff. Set `reconnectMs: 0` to require manual reconnect. Cached views remain readable only through the original verified deadline. The initial read still requires explicit approval. Writes and background requests cannot proceed on an unavailable verdict. Return `false` for denials and malformed responses. Abort the host signal on revocation.

Use the default review mode unless the server atomically deduplicates identical operations and keeps receipts for the full retry lifetime. A 60-second claim coordinates workers. A lost reply permits only an exact retry under durable receipt policy. Without that guarantee an expired claim is held for review. Do not perform independent external side effects inside a retried database transaction. Use an outbox for those effects. Standalone clients reject uncertain sends. Cache keys must identify exactly one collection and parameter set.

Call `await session.logout()` before switching accounts. It closes same-runtime views and fences transactions durably. Propagate revocation through the host AbortSignal in every runtime and invalidate server credentials immediately. A suspended offline device cannot observe a remote logout until signaled or its lease expires. Session close stops local activity without erasing the namespace. Low-level deleteNamespace destroys data and is unsuitable for logout. Retain quarantined records for independent lookup. Use `reviewSyncOperation` with a privileged verify callback, operator, reason and evidence, confirming the prior result or verifying no effect and stopped workers. Never replay a held ID. Only after verified no effect may the host approve a new operation with a fresh ID. Keep confirmation and reissue authorization in the host audit log.

## Managed Sync 4.8

Before upgrading a managed engine, stop writers and follow the [4.8 receipt review and session migration](docs/managed-48.md). This supersedes the 4.7 server wiring above.

## Transactional clusters in 4.10

**Breaking within 4.x.** Stop old writers and subscribers together. Isolate each tenant in a separate engine with a dedicated journal stream, authenticated bus channel and trusted readers. Rotate the stream identity on rebuild. A legacy cursor, change-log export or spill table cannot establish a complete transaction boundary. Discard replica caches and verify a fresh baseline offline. Do not mix old and new fleets. Standalone engines remain available. Direct bus rows require `syntheticCluster: true` in offline tests only.

1. Apply `postgresChangeJournalMigration` from `@absolutejs/sync/postgres`, the receipt migration and `syncCheckpointMigration` from `@absolutejs/sync/engine` for durable consumers. Supply a host codec with authenticated encryption and retained decryption keys. Limit database access to the trusted worker. Use JSON-safe row projections within 10,000 changes and invalidations combined and 8 MiB per batch.
2. Use the same transaction adapter for the journal, durable mutation runner and session fence. Keep all business writes in the supplied transaction and record every affected table through actions. For schedules provide a transaction. For other writers append one complete batch inside the business transaction and roll back on any error. A custom ChangeJournal must serialize commits per tenant and stream, return contiguous complete batches and throw on gaps or uncertain reads.
3. Recheck tenant and permissions against current server state. Resolve reads from an authoritative snapshot at least as recent as the journal. Avoid lagging read replicas. Connect before accepting traffic. Polling defaults to one second and supports 10 to 30000 ms. Disconnect closes sessions. A gap, failed refresh or five-second poll timeout clears sessions. Reconnect with a fresh verified snapshot. Monitor capacity and tune retention for the slowest consumer.

```ts
const journal = createPostgresChangeJournal(db, { tenant, stream, codec })
const engine = createSyncEngine({
  journal, journalTenant, sessionKey, authorizeSession, durableMutations
})
const disconnect = await engine.connectCluster(bus)
// Include the old verified session keys in the permission change.
await db.transaction(async tx => {
  await revoke(tx, oldKey)
  await journal.append(tx, { invalidations: [oldKey], changes: [] })
})
engine.wakeJournal()
```

Local invalidateSession alone cannot notify other processes. Lost wakeups are recovered by polling. Live permission checks remain necessary throughout. Use opaque instance IDs and isolate probe traffic. Managed engines with journals reject direct applyChange, connectSource and row streams. Standalone streamChanges is for transient inspection only.

```ts
const feed = createJournalConsumer(journal, {
  consumer, account, configuration, store, authorize, verifyReview
})
// Once offline, after verifying the snapshot matches this exact position
await feed.review({ action: 'adopt', accepted: baseline, expected: 0,
  workersStopped: true, actor, evidence })
const work = await feed.claim()
if (work) {
  await commitEntireBatch(work.batch)
  await work.acknowledge()
}
```

Authorize each consumer for the whole stream, including invalidations. Use a stable consumer ID and protected createPostgresCheckpointStore. After interruption inspect the checkpoint and stop all workers. Confirm only an independently verified complete batch with its exact attempt, next sequence and expected checkpoint revision. Use repair only after proving no effect. Never skip a partly applied batch. After retention loss require reviewed resync against a new verified snapshot with the expected revision and evidence. Only trusted operators may call trim through a verified safe sequence. Acknowledgement records progress separately from downstream effects.

### 4.12 migration inventories

Import captureMigrationInventory, migrationDifference and reconcileOnlineMigration from @absolutejs/sync/engine on the server. Pin tenant, stream, reviewed schema and the complete ordered table and primary-key list. Read the sequence and every row in one repeatable snapshot. Use a bounded, lossless projection including all protected columns. Encode timestamps, decimals and unsafe integers as exact strings consistently across database and CDC. Treat the inventories as sensitive. A digest covers the schema, keys, content and position. Compare independent copies at the same position and approve the exact difference digest before changing data.

For an online rehearsal, enroll every writer in createTransactionalCdc with a protected PostgreSQL, MySQL InnoDB or SQLite journal. Capture the baseline at the journal head. During cutover take a writer lock shared by all writers, read the current head under that lock and supply it as fence. Supply scan on the locked transaction. Use a dedicated connection for committed journal reads. Keep the lock through the migration decision. SQLite requires BEGIN IMMEDIATE. Do not permit bypass writes or DDL. Missing batches, an unrecorded change, a moving fence or retention loss stop admission. Use an offline comparison for writers without complete capture. See tests/cdcFixture.ts for the common journal drill.
