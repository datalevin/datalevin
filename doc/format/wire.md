# Wire Protocol

The JVM client/server protocol (`src/datalevin/protocol.clj`,
`client/*`, `server/*`). The Rust client implements this format
byte-for-byte; the JVM server is the reference. Payload values are
Nippy (`doc/nippy.md`); message *shapes* below are Clojure maps read
through the Nippy codec.

## Framing

Every message is one frame:

| Bytes | Meaning |
|---|---|
| 1 | Format byte: low nibble is the format code (`0x01` transit, `0x02` nippy); bit `0x10` is the zstd flag |
| 4 | Big-endian unsigned length of the **whole frame including these 5 bytes** |

Constants (`src/datalevin/constants.clj:432-437`): header size 5,
transit `0x01`, nippy `0x02`, format mask `0x0F`, zstd flag `0x10`.

Rules:

- Length `< 5` is corruption. Payload length (frame − 5) must not
  exceed the negotiated receive limit (`:max-message-size`, default
  `WireCompression/DEFAULT_MAX_MESSAGE_SIZE`); violation raises
  `:protocol/message-too-large` with `:size` and `:max-message-size`.
- A zstd-flagged frame received without negotiated zstd support is
  refused ("Received compressed wire message without negotiated
  support").
- Unknown format code: "Unknown wire message format" with
  `:format` / `:format-code`.
- Rust R1a implements **nippy only**. Transit payloads (format 1)
  are refused by name. A rejected frame whose length is bounded by
  the size limit has its payload drained before the error returns,
  keeping the stream aligned; oversized/corrupt lengths and
  mid-frame read failures leave alignment uncertain, and the
  connection is discarded (poisoned) rather than pooled — unread
  payload bytes would otherwise be parsed as the next frame's
  header.
- A zstd-flagged payload is `4-byte BE uncompressed length ++
  standard zstd frame` (Java `WireCompression`); the receiver
  validates the declared length against the size limit before
  decoding and checks the decoded length matches.
- Writers may grow/retry buffers on overflow transparently (a
  compressed frame can fit when the raw encoding overflows); this is
  a local concern, invisible on the wire beyond the final frame.
- **Compression starts only after negotiation.** The
  `:set-client-id` registration exchange is always uncompressed in
  both directions (with a zero threshold, configured compression
  would otherwise compress the registration frame itself, which the
  server — still on default wire opts — rejects). Compression is
  enabled only once capabilities have been exchanged and negotiated
  opts applied.

## Negotiation

Connect order (mirrored by the Rust client, verified against the
JVM server):

1. `:authentication` on a temporary connection →
   `:authentication-ok` (`{:client-id ...}`) or
  `:error-response`. Password-hashing-capacity busy replies
  (`:server/busy` + `:reason :password-hashing-capacity` +
  `:retryable? true`) are retried with backoff inside the auth
  deadline. The returned client-id becomes the **pool session id**;
  the temporary connection is closed.
2. Each pooled connection opens with `:set-client-id` carrying that
   pool id (or an invented id for anonymous pools) plus the client's
   wire capabilities; the server replies `:set-client-id-ok` with its
   own `:wire-capabilities`, and only then are compression and limits
   negotiated for that connection (`protocol.clj:65-153`). Stores
   opened on the session are visible from every pooled connection of
   the pool, which is what makes `:reopen` recovery work pool-wide.
3. Wire options (`protocol.clj:65-153`): `:wire-compression`
  (`:none`/`:zstd`), `:wire-compression-threshold`,
  `:wire-compression-level`, `:max-message-size`. Local defaults:
  compression negotiates down to what the peer advertises; a peer
  advertising `:compression-settings?` supplies threshold/level.
- Capabilities that gate features: `:prepared-read?`,
  `:prepared-update?`, `:prepared-write?`, `:prepared-query?`,
  `:prepared-pull?` (pull requires read + storage-read too),
  `:storage-read?`, `:compression-settings?`. A Rust client must
  refuse (by name) to use a prepared/storage feature the peer did
  not negotiate, rather than sending legacy shapes blind.

Rust R1a does **not** advertise `:storage-read?` yet: storage-read
replies wrap stored bytes in the Nippy custom type `::stored-data`
(`read_encode.clj`, custom id 22881), which the Rust decoder does not
implement. With the capability off, the server answers the same
operations with ordinary logical values, so KV reads and pulls work
unchanged; prepared pull stays gated off until the decoder lands.

Server-side prepared handles are **per-connection** (`LinkedHashMap`
on the connection attachment), bounded, LRU-evicted
(`datalevin.prepared`), and lost on reconnect — see Prepared below.

## Session renewal

A `:reconnect` response means the connection's session expired
server-side and the request was **not executed**. Recovery mirrors
`client.session/renew!`:

- Renewal is **single-flight**: one thread re-authenticates on a
  temporary connection with the pool's stored credentials,
  publishes the new client-id, and retires the old pool; concurrent
  threads wait for that attempt and then reuse the new session.
  Waiting is deadline-aware (condvar with remaining-budget timeout,
  never an unbounded mutex): a waiter whose deadline expires while
  the owner is still authenticating fails with a renewal timeout
  instead of blocking until the owner finishes, and every success
  return rechecks the caller's deadline first.
- Every pooled connection belongs to a session **generation**.
  Renewal bumps the generation, closes idle connections of the old
  generation, and discards borrowed old-generation connections on
  release. A connection opened while renewal is in flight (hence
  registered with the expired id) is likewise discarded, never
  reused.
- Reopening a socket with the same expired client-id is not
  renewal: registration succeeds unauthenticated, the next request
  draws `:reconnect` again, and the cycle repeats until timeout.

Authentication always happens, including with nil credentials
(`:username`/`:password` nil), exactly like the JVM client; the
server rejects nil credentials immediately, so an anonymous
connect fails fast with "Failed to authenticate" instead of
looping on `:reconnect`.

## Pool synchronization and deadlines

All mutable pool state (idle queue, live count, waiter count,
closed flag, session generation/client-id) lives under **one
mutex** with its condvar, so checkout/release/renewal observe a
single consistent snapshot and wakeups cannot be lost between
separate locks. Slots are reserved under the lock and connections
opened outside it, then re-validated under it (generation, closed,
deadline) before being handed out.

One request deadline bounds the whole call: checkout waits,
TCP connect (`connect_timeout` with the remaining budget, not the
OS default), authentication/registration, and every socket
read/write — socket timeouts are refreshed to the *remaining*
budget before each underlying syscall (via deadline-reader/writer
wrappers), not just per frame, so a response delivered in many
fragments cannot stretch the wait past the deadline by restarting
the timeout on each fragment read.
Checkout re-checks the deadline before returning an idle
connection and after a fresh connect, so it never hands out a
connection at or after the deadline.

## Requests and responses

Requests are maps with `:type` (keyword command name). Responses:

| `:type` | Meaning |
|---|---|
| `:command-complete` | Success; `:result` carries the value |
| `:error-response` | Failure; `:message` text + `:err-data` map (`:error` keyword key mirrors `ex-data`) |
| `:reopen` | Database moved/lost; `:db-name`, `:db-type` — client reopens and retries the request |
| `:reconnect` | Session expired; request not executed — client renews the session (see Session renewal) and retries |
| `:authentication-ok` | Auth success; `:client-id` |
| `:copy-out-response` + batches + `:copy-done` | Streamed large result (see below) |
| `:copy-in-response` / `:copy-done` | Server ready for copy-in batches (file copy, R1b; the Rust client does not send copy-in) |

Command classification (read-only? write? HA admission? client-op
dedup?) lives in `src/datalevin/command.clj` `properties` — every
wire command has an explicit entry there; the tables must agree
with the server handler table. The Rust client mirrors the
read-only/write distinction for retry safety:

- **Reads** may be replayed after ambiguous transport failure.
- **Writes with client-op metadata** (`:client-op-id` +
  `:client-op-hash` + `:client-op-response-kind`) are deduplicated
  server-side (`datalevin.client-op`): the server persists the op
  id and result atomically with the mutation, so a retry returns
  the recorded outcome instead of reapplying.
- **Writes without client-op metadata** that fail ambiguously are
  *indeterminate*: the client raises `:ha/write-indeterminate`
  rather than retrying blindly.
- **Uncertainty is preserved across retries** (JVM request budget,
  `client.request/failure`): once a non-read-only request has been
  sent without a definitive response, *any* later failure —
  including a connect/checkout failure on a retry attempt that
  never sent, or deadline expiry — is reported as
  `:ha/write-indeterminate`, never as the raw transport error. An
  error response on a later attempt likewise does not clear
  uncertainty — it may be an admission/auth/busy rejection before
  dedup against the original operation — so it is merged underneath
  the indeterminate error instead of being returned as-is; only a
  command-complete clears it. The error data merges the original
  request's `:client-op-id`,
  `:client-op-hash` and `:client-op-response-kind` plus
  `:indeterminate? true`, `:outcome :unknown`, `:retryable? false`,
  `:type`, `:db-name`, `:endpoint` and a `:termination-reason`.
  Replay is allowed only when the request is transport-replay-safe
  (`client.ha/transport-replay-safe?`): a non-writing read-only
  command, or a client-op command (`:tx-data`, `:tx-data+db-info`,
  `:tx-data-prepared`, `:tx-data-ack`, `:transact-kv`, `:update-kv`)
  with complete metadata. Replaying reuses the same operation id,
  so the server returns its recorded outcome; in the Rust facade,
  catch the error, take `error.client_op_id()`, and retry with
  `Database::transact_with_op` and the same tx data. A fresh
  invocation (new operation id) is not a safe retry.
- **Protocol/decode failures are never replayed.** A frame that
  fails to decode (unknown Nippy type, oversized, bad format) fails
  the call at once; only transport failures (closed/reset/timed-out
  socket) enter the replay rules above. Replaying a decode failure
  loops on the same poisoned reply.
- **`:reopen`** reopens the named store through the pool
  (`:open`/`:open-kv` with `:opts {:db-name ...}`, no schema) and
  retries the request; **`:reconnect`** drops the connection and
  retries on a fresh one. Both share the request deadline.
- Every store request carries `:writing?` (the JVM always sends it;
  it selects an existing-transaction store server-side).
- Transaction writes are `:tx-data+db-info` with `:mode :request`
  and `:args [db-name txs simulated?]`; `simulated?` **must be the
  last arg and `false`** for a real commit (a truthy last arg runs
  the transaction as a simulation that commits nothing). The
  client-op hash is the upper-case hex SHA-256 of the Nippy freeze of
  `[:tx-data+db-info db-name false txs]` (`client_op.clj`), and the
  client-op id is a fresh random UUID per call.

Server-selected retry (`:server/busy` + `:retryable? true`) backs
off (25 ms doubling, capped 200 ms) inside the request deadline.

Request budgets (`client/request.clj`): each public call carries a
deadline (timeout + HA allowance); transport, restoration, and HA
retries share it. Exhaustion raises `:socket/timeout` with the
phase. Cancellation/closed-client raises `:client/closed`.

### Custom KV range pages

`:custom-range-page` takes `:args [db-name dbi page-size key-range key-type
value-type position]` and returns `[pairs next-position]`. Send `nil` as the
first position, then pass each returned position back with the same range
and types. The result contains at most `page-size` pairs. A `nil` next
position ends the scan.

The position identifies the last stored key and, in a list DBI, its last
stored item. It remains usable if that pair is deleted between pages.
Backward ranges reverse the order of keys. Items within a key still ascend.

## Copy-out streaming

When a collection result has **1,000 or more** items
(`+wire-datom-batch-size+ 1000`, `constants.clj:392`) — query/pull/
datom-scan results via `write-or-copy-result!`, and transaction
results whose `:tx-data` + `:tempids` counts reach 1,000 via
`write-tx-response!` — the server streams instead of one frame:

1. `{:type :copy-out-response ...}` header, optionally with
   `:copy-result-type :map|:set`, `:copy-meta`, and (for tx
   responses) the response meta merged in (`:db-info`,
   `:new-attributes`, ...).
2. Batch frames, each a sequential of up to 1,000 items
   (`partition` of the data; tx batches are the tx datoms followed
   by flattened tempid map entries).
3. `{:type :copy-done ...}`; an `:error-response` may replace it
   mid-stream, in which case the partial items are discarded.

The client reassembles the items (vector by default, set or map
per `:copy-result-type`), mirroring `client.copy/receive-result!`.
For transaction ops it then applies `client.response/
decode-tx-response`: leading datom items become `:tx-data`, the
remaining entries become the `:tempids` map, and `:db-info` /
`:new-attributes` meta is retained.

**Never pool a connection with unread copy frames.** Any failure
mid-stream (EOF, decode error, unexpected frame) leaves the rest
of the stream unread and would shift every later response on that
connection. The Rust client marks such connections closed and the
pool discards them; a raw copy frame reaching the session layer is
likewise discarded, never returned as a result. Binary-chunks
copy-out (file copy) is drained through `:copy-done` to stay
aligned, then refused by name; the Rust client issues no file-copy
requests and sends no copy-in.

## Prepared operations

A request map may carry `::prepared/id` metadata (the locally
assigned handle id). On first use over a connection the client
sends the full message with `:prepare-id <id>` added and metadata
stripped; the server registers a bounded LRU entry and remembers
the *type* (not the payload). Subsequent uses send
`{:type :execute-prepared :handle <id> :value <args[2]> :writing? ...}`
where `:value` **replaces `args[2]` wholesale** server-side — for
`:q` it must therefore be the whole inputs vector, starting with
`:remote-db-placeholder`, not just the extra caller inputs.
plus client-op/HA fields for the write kinds. Gating:

| Message type | Required capability |
|---|---|
| `:q` | `:prepared-read?` + `:prepared-query?` |
| `:update-kv` | `:prepared-read?` + `:prepared-update?` |
| `:tx-data-prepared` | `:prepared-write?` |
| others (reads/pull) | `:prepared-read?` (+ pull additionally needs `:prepared-pull?`, `:prepared-read?`, `:storage-read?`) |

`:prepared/missing` on execute → client evicts the handle and
re-registers the full form once. `:prepared/unsupported` /
`:prepared/invalid-handle` are terminal for that feature. A
`prepared-handles` cache may also be seeded by compact pull
decoders (`pull-wire`) on the same connection.

## Pull wire (`pull-wire`, `read-encode`)

Prepared scalar pull replies use a compact layout: a connection-
owned template of ≤64 distinct keyword keys; repeated result keys
are omitted from the payload and restored by mask. Values remain
ordinary Nippy values; only key repetition is compressed. `read-encode`
carries the symmetric read-side key encoding. The Rust client
implements the decoder when it implements prepared pull (R1a);
the layout is negotiated implicitly by the first response carrying
a layout id.

## Native request path

Requests may defer native-value decoding: the server first reads
routing fields with a stub reader (native values become placeholder
UUIDs, flagged via metadata), and only after authorization/
admission re-decodes the retained frame bytes with real
deserializers (`protocol.clj:404-462`, `resolve-native-request`).
Wire-visible effect for the Rust client: none beyond frame shape —
requests are ordinary Nippy maps; responses may contain native
values that the Rust decoder must handle or refuse by name
(plan section 6).

## Notifications

`:db-changes` is a long-poll with `:args [db-name token
timeout-ms]`: `token` is `nil` or a UUID from a previous response,
and `timeout-ms` must be an integer in `[0, 1000]` (the server
rejects anything else). The request blocks up to the timeout, then
completes with `{:token uuid :changed? bool :db-name name}`; the client
re-issues with the new token. A `nil` token returns the current one at
once, with `:changed?` false. Rust's `Database::listen` is one round, and
`Database::on_change` is the polling loop.

## R1a scope vs later

R1a covers: framing, nippy payloads, negotiation (compression +
capabilities), auth, sessions/pool/reconnect/reopen, prepared
query handles (prepared pull/read/update/write handles are gated
by capability and exercised later), the server-executed subset of
`q`/`pull`/prepared queries (single remote database only — see
`query.clj:125 only-remote-db`; `explain` answers with a JVM plan
object the Rust client refuses by name), KV operations
(`open-kv`/`open-dbi`/`transact-kv`/`get-value`), single-shot
transactions (`:tx-data+db-info` request mode),
`datoms`/`seek-datoms`/`entity` reads, and `listen-db!`
(`:db-changes`).

Out of R1a: HA routing/failover and replica reads (R1b), file copy
(binary-chunks copy-out drained and refused; copy-in sending not
implemented), explicit transactions (`:open-transact` family; only
single-shot request-mode transactions land in R1a), client-side
query execution against a remote store (R5c), transit payloads
(not implemented), and storage-read replies (`::stored-data`
decoder; the capability is not advertised).
