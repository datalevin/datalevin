package datalevin;

import datalevin.llm.LlamaEmbedder;
import datalevin.llm.LlamaGenerator;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Function;

import clojure.lang.Keyword;
import clojure.lang.Symbol;

/**
 * Static entry point for the high-level Java API.
 *
 * <p>This class creates typed handles for local Datalog databases, local KV
 * stores, and remote admin clients. It also exposes small builder and utility
 * helpers used throughout the Java wrapper layer.
 */
public final class Datalevin {

    /** Database type constant for Datalog databases. */
    public static final String DB_DATALOG = "datalog";
    /** Database type constant for KV databases. */
    public static final String DB_KV = "kv";
    /** Database type constant for engine databases. */
    public static final String DB_ENGINE = "engine";

    /** Prepares a reusable pull against a database value or connection. */
    public static PreparedRead preparePull(Object db, Object selector) {
        return preparePull(db, selector, null);
    }

    /** Prepares a reusable pull with the same options as the Clojure pull API. */
    public static PreparedRead preparePull(Object db, Object selector, Map<?, ?> opts) {
        UdfCallbackScope scope = DatabaseValue.callbackScope(db);
        return UdfCallbackScope.call(scope, () -> {
            Object view = PreparedRead.view(db);
            Object pattern = DatalevinForms.pullSelectorInput(selector);
            Object prepared = opts == null
                ? ClojureRuntime.core("prepare-pull", view, pattern)
                : ClojureRuntime.core("prepare-pull", view, pattern, DatalevinForms.optionsInput(opts));
            return new PreparedRead(prepared, DatalevinForms::lookupRefInput,
                                    false, db);
        });
    }

    /**
     * Prepares a query from EDN text, a form, or a typed builder. Execute with
     * a list of the remaining :in values, excluding the initial database.
     */
    public static PreparedRead prepareQuery(Object db, Object query) {
        UdfCallbackScope scope = DatabaseValue.callbackScope(db);
        return UdfCallbackScope.call(scope, () -> {
            Object form = query instanceof DatalogQuery typed
                ? typed.buildForm() : DatalevinForms.queryFormInput(query);
            Object prepared = ClojureRuntime.core(
                    "prepare-q", PreparedRead.view(db), form);
            return new PreparedRead(prepared, PreparedRead.queryInput(query),
                                    true, db);
        });
    }

    /** Prepares a KV point read with the default data types and value-only result. */
    public static PreparedRead prepareGetValue(Object kv, String dbi) {
        return prepareGetValue(kv, dbi, null, null, true);
    }

    /** Prepares a KV point read with an explicit key type. */
    public static PreparedRead prepareGetValue(Object kv, String dbi, Object kType) {
        return prepareGetValue(kv, dbi, kType, null, true);
    }

    /** Prepares a KV point read with explicit key and value types. */
    public static PreparedRead prepareGetValue(Object kv, String dbi, Object kType, Object vType) {
        return prepareGetValue(kv, dbi, kType, vType, true);
    }

    /** Prepares a KV point read, optionally returning both the key and value. */
    public static PreparedRead prepareGetValue(Object kv, String dbi, Object kType,
                                               Object vType, boolean ignoreKey) {
        Object keyType = DatalevinForms.typeInput(kType == null ? "data" : kType);
        Object valueType = DatalevinForms.typeInput(vType == null ? "data" : vType);
        Object prepared = ClojureRuntime.core("prepare-get-value", PreparedRead.view(kv),
                                              dbi, keyType, valueType, ignoreKey);
        return new PreparedRead(prepared,
                key -> DatalevinForms.kvInput(key, keyType), false, kv);
    }

    /** Executes a prepared pull, query, or KV point read. */
    public static Object executePrepared(PreparedRead prepared, Object input) {
        return prepared.execute(input);
    }

    /** Executes a local prepared pull or KV read against an explicit view. */
    public static Object executePrepared(PreparedRead prepared, Object view, Object input) {
        return prepared.execute(view, input);
    }

    /** Transacts synchronously and returns :transacted instead of a report. */
    public static Object transactAck(Connection conn, Object txData) {
        return conn.transactAck(txData);
    }

    /** Transacts synchronously with metadata and returns :transacted. */
    public static Object transactAck(Connection conn, Object txData, Map<?, ?> txMeta) {
        return conn.transactAck(txData, txMeta);
    }

    /** Atomically backfills AVE indexing for a :db/noindex attribute. */
    public static Map<?, ?> indexAttr(Connection conn, Object attr) {
        return conn.indexAttr(attr);
    }

    private Datalevin() {
    }

    /**
     * Returns JSON API metadata such as version and supported operations.
     */
    public static Map<String, Object> apiInfo() {
        return JsonBridge.asMap(JsonBridge.call("api-info"));
    }

    /**
     * Executes a raw JSON API operation without arguments.
     */
    public static Object exec(String op) {
        return JsonBridge.call(op);
    }

    /**
     * Executes a raw JSON API operation with the given argument map.
     * If decoding a map or set would merge keys or elements, the result
     * retains that collection's {@code ~map} or {@code ~set} JSON tag.
     */
    public static Object exec(String op, Map<String, ?> args) {
        return JsonBridge.call(op, args);
    }

    /**
     * Creates an anonymous in-memory-like Datalog connection managed by the
     * underlying Datalevin runtime.
     */
    public static Connection createConn() {
        return new Connection(ClojureRuntime.core("create-conn"));
    }

    /**
     * Creates or opens a Datalog connection rooted at {@code dir}.
     */
    public static Connection createConn(String dir) {
        return new Connection(ClojureRuntime.core("create-conn", dir));
    }

    /**
     * Creates or opens a Datalog connection with a raw schema map.
     */
    public static Connection createConn(String dir, Map<?, ?> schema) {
        return new Connection(ClojureRuntime.core("create-conn",
                                                 dir,
                                                 DatalevinForms.schemaInput(schema)));
    }

    /**
     * Creates or opens a Datalog connection with a typed schema builder.
     */
    public static Connection createConn(String dir, Schema schema) {
        return new Connection(ClojureRuntime.core("create-conn",
                                                 dir,
                                                 schema == null ? null : schema.buildForm()));
    }

    /**
     * Creates or opens a Datalog connection with a raw schema map and options.
     */
    public static Connection createConn(String dir, Map<?, ?> schema, Map<?, ?> opts) {
        return new Connection(ClojureRuntime.core("create-conn",
                                                 dir,
                                                 DatalevinForms.schemaInput(schema),
                                                 DatalevinForms.optionsInput(opts)));
    }

    /**
     * Creates or opens a Datalog connection with a typed schema builder and
     * options.
     */
    public static Connection createConn(String dir, Schema schema, Map<?, ?> opts) {
        return new Connection(ClojureRuntime.core("create-conn",
                                                 dir,
                                                 schema == null ? null : schema.buildForm(),
                                                 DatalevinForms.optionsInput(opts)));
    }

    /**
     * Creates a Datalog connection by bulk-loading Datom values.
     */
    public static Connection initDb(Object datoms) {
        return connFromDatoms(datoms, null, null, null);
    }

    /**
     * Opens a local or remote Datalog database and bulk-loads Datom values.
     * {@code dir} may be a directory or an authenticated {@code dtlv://} URI.
     */
    public static Connection initDb(Object datoms, String dir) {
        return connFromDatoms(datoms, dir, null, null);
    }

    /**
     * Opens a local or remote Datalog database and bulk-loads Datom values
     * with a raw schema map. {@code dir} may be a directory or a {@code dtlv://} URI.
     */
    public static Connection initDb(Object datoms, String dir, Map<?, ?> schema) {
        return connFromDatoms(datoms, dir, DatalevinForms.schemaInput(schema), null);
    }

    /**
     * Opens a local or remote Datalog database and bulk-loads Datom values
     * with a typed schema builder. {@code dir} may be a directory or a {@code dtlv://} URI.
     */
    public static Connection initDb(Object datoms, String dir, Schema schema) {
        return connFromDatoms(datoms, dir, schema == null ? null : schema.buildForm(), null);
    }

    /**
     * Opens a local or remote Datalog database and bulk-loads Datom values
     * with a raw schema map and options. {@code dir} may be a directory or a {@code dtlv://} URI.
     */
    public static Connection initDb(Object datoms, String dir, Map<?, ?> schema, Map<?, ?> opts) {
        return connFromDatoms(datoms,
                              dir,
                              DatalevinForms.schemaInput(schema),
                              DatalevinForms.optionsInput(opts));
    }

    /**
     * Opens a local or remote Datalog database and bulk-loads Datom values
     * with a typed schema builder and options. {@code dir} may be a directory or a {@code dtlv://} URI.
     */
    public static Connection initDb(Object datoms, String dir, Schema schema, Map<?, ?> opts) {
        return connFromDatoms(datoms,
                              dir,
                              schema == null ? null : schema.buildForm(),
                              DatalevinForms.optionsInput(opts));
    }

    /**
     * Bulk-loads Datom values into an existing connection and returns it.
     */
    public static Connection fillDb(Connection conn, Object datoms) {
        Objects.requireNonNull(conn, "conn");
        return conn.fillDb(datoms);
    }

    /**
     * Transacts raw transaction data and returns the transaction report after
     * the transaction commits.
     */
    public static Map<?, ?> transact(Connection conn, Object txData) {
        Objects.requireNonNull(conn, "conn");
        return conn.transact(txData);
    }

    /**
     * Transacts typed transaction data and returns the transaction report after
     * the transaction commits.
     */
    public static Map<?, ?> transact(Connection conn, TxData txData) {
        Objects.requireNonNull(conn, "conn");
        return conn.transact(txData);
    }

    /**
     * Transacts raw transaction data with optional transaction metadata.
     */
    public static Map<?, ?> transact(Connection conn, Object txData, Map<?, ?> txMeta) {
        Objects.requireNonNull(conn, "conn");
        return conn.transact(txData, txMeta);
    }

    /**
     * Transacts typed transaction data with optional transaction metadata.
     */
    public static Map<?, ?> transact(Connection conn, TxData txData, Map<?, ?> txMeta) {
        Objects.requireNonNull(conn, "conn");
        return conn.transact(txData, txMeta);
    }

    /**
     * Transacts raw transaction data asynchronously on {@code conn}.
     */
    public static CompletableFuture<Map<?, ?>> transactAsync(Connection conn, Object txData) {
        Objects.requireNonNull(conn, "conn");
        return conn.transactAsync(txData);
    }

    /**
     * Transacts raw transaction data asynchronously on {@code conn} with
     * optional transaction metadata.
     */
    public static CompletableFuture<Map<?, ?>> transactAsync(Connection conn,
                                                             Object txData,
                                                             Map<?, ?> txMeta) {
        Objects.requireNonNull(conn, "conn");
        return conn.transactAsync(txData, txMeta);
    }

    /**
     * Applies raw transaction data against {@code conn}'s current database
     * value without committing and returns the simulated transaction report.
     */
    public static Map<?, ?> txDataToSimulatedReport(Connection conn, Object txData) {
        Objects.requireNonNull(conn, "conn");
        return conn.txDataToSimulatedReport(txData);
    }

    /**
     * Applies typed transaction data against {@code conn}'s current database
     * value without committing and returns the simulated transaction report.
     */
    public static Map<?, ?> txDataToSimulatedReport(Connection conn, TxData txData) {
        Objects.requireNonNull(conn, "conn");
        return conn.txDataToSimulatedReport(txData);
    }

    /**
     * Resolves an entity id or lookup ref against a database value,
     * such as {@code :db-after} from a simulated transaction report.
     */
    public static Object entid(Object db, Object eid) {
        Objects.requireNonNull(db, "db");
        return ClojureRuntime.core("entid", db, DatalevinForms.lookupRefInput(eid));
    }

    /**
     * Returns a touched entity map from a database value.
     */
    public static Object entity(Object db, Object eid) {
        Objects.requireNonNull(db, "db");
        Object entity = ClojureRuntime.core("entity", db, DatalevinForms.lookupRefInput(eid));
        if (entity == null) {
            return null;
        }
        return ClojureRuntime.core("touch", entity);
    }

    /**
     * Returns a bridge-safe touched entity map from a database value.
     */
    public static Map<?, ?> entityMap(Object db, Object eid) {
        Objects.requireNonNull(db, "db");
        Object entity = ClojureRuntime.core("entity", db, DatalevinForms.lookupRefInput(eid));
        if (entity == null) {
            return null;
        }
        return (Map<?, ?>) ClojureCodec.bridgeOutput(ClojureRuntime.core("touch", entity));
    }

    /**
     * Pulls one entity from a database value using a raw selector.
     */
    public static Map<?, ?> pull(Object db, Object selector, Object eid) {
        Objects.requireNonNull(db, "db");
        return (Map<?, ?>) ClojureRuntime.core("pull",
                                              db,
                                              DatalevinForms.pullSelectorInput(selector),
                                              DatalevinForms.lookupRefInput(eid));
    }

    /**
     * Pulls one entity from a database value using a typed selector.
     */
    public static Map<?, ?> pull(Object db, PullSelector selector, Object eid) {
        return pull(db, (Object) selector, eid);
    }

    /**
     * Pulls many entities from a database value using a raw selector.
     */
    public static List<?> pullMany(Object db, Object selector, List<?> eids) {
        Objects.requireNonNull(db, "db");
        return (List<?>) ClojureRuntime.core("pull-many",
                                            db,
                                            DatalevinForms.pullSelectorInput(selector),
                                            DatalevinForms.entityIdsInput(eids));
    }

    /**
     * Pulls many entities from a database value using a typed selector.
     */
    public static List<?> pullMany(Object db, PullSelector selector, List<?> eids) {
        return pullMany(db, (Object) selector, eids);
    }

    /**
     * Returns the number of distinct values for an attribute in a database
     * value.
     */
    public static long cardinality(Object db, Object attr) {
        Objects.requireNonNull(db, "db");
        return ClojureCodec.javaLong(ClojureRuntime.core("cardinality",
                                                         db,
                                                         DatalevinForms.datalogAttrInput(attr)));
    }

    /**
     * Collects query-planner statistics for all attributes in a database value.
     */
    public static Object analyze(Object db) {
        Objects.requireNonNull(db, "db");
        return ClojureRuntime.core("analyze", db);
    }

    /**
     * Collects query-planner statistics for one attribute in a database value.
     */
    public static Object analyze(Object db, Object attr) {
        Objects.requireNonNull(db, "db");
        return ClojureRuntime.core("analyze",
                                   db,
                                   DatalevinForms.datalogAttrInput(attr));
    }

    /**
     * Registers a transaction listener with an auto-generated key.
     */
    public static Object listen(Connection conn, Consumer<Map<?, ?>> listener) {
        Objects.requireNonNull(conn, "conn");
        return conn.listen(listener);
    }

    /**
     * Registers or replaces a transaction listener under {@code key}.
     */
    public static Object listen(Connection conn, Object key, Consumer<Map<?, ?>> listener) {
        Objects.requireNonNull(conn, "conn");
        return conn.listen(key, listener);
    }

    /**
     * Removes a transaction listener by key.
     */
    public static void unlisten(Connection conn, Object key) {
        Objects.requireNonNull(conn, "conn");
        conn.unlisten(key);
    }

    /** Subscribes to committed changes to a remote database. */
    public static Object listenDb(Connection conn, Consumer<Map<?, ?>> listener) {
        Objects.requireNonNull(conn, "conn");
        return conn.listenDb(listener);
    }

    /** Registers or replaces a remote database subscription under {@code key}. */
    public static Object listenDb(Connection conn, Object key, Consumer<Map<?, ?>> listener) {
        Objects.requireNonNull(conn, "conn");
        return conn.listenDb(key, listener);
    }

    /** Stops a remote database subscription. */
    public static void unlistenDb(Connection conn, Object key) {
        Objects.requireNonNull(conn, "conn");
        conn.unlistenDb(key);
    }

    /** Atomically updates one embedded KV value with default data types. */
    public static Object updateKv(KV kv, String dbi, Object key, Function<Object, ?> fn) {
        Objects.requireNonNull(kv, "kv");
        return kv.update(dbi, key, fn);
    }

    /** Atomically updates one embedded KV value with explicit types. */
    public static Object updateKv(KV kv, String dbi, Object key, Function<Object, ?> fn,
                                   Object kType, Object vType) {
        Objects.requireNonNull(kv, "kv");
        return kv.update(dbi, key, fn, kType, vType);
    }

    /** Atomically updates one embedded KV value using extra arguments. */
    public static Object updateKv(KV kv, String dbi, Object key, UdfFunction fn,
                                   Object kType, Object vType, List<?> args) {
        Objects.requireNonNull(kv, "kv");
        return kv.update(dbi, key, fn, kType, vType, args);
    }

    /** Atomically updates a local or remote KV value using restricted function source. */
    public static Object updateKv(KV kv, String dbi, Object key, String source) {
        Objects.requireNonNull(kv, "kv");
        return kv.update(dbi, key, source);
    }

    /** Atomically updates a local or remote KV value using function source and extra arguments. */
    public static Object updateKv(KV kv, String dbi, Object key, String source,
                                   Object kType, Object vType, Object... args) {
        Objects.requireNonNull(kv, "kv");
        return kv.update(dbi, key, source, kType, vType, args);
    }

    /**
     * Returns the KV handle backing a Datalog connection.
     *
     * <p>The returned handle is borrowed from {@code conn}. Closing it does not
     * close the underlying store; close the Datalog connection instead.
     */
    public static KV datalogKV(Connection conn) {
        Objects.requireNonNull(conn, "conn");
        return conn.datalogKV();
    }

    /**
     * Returns an anonymous connection managed by the Datalevin runtime.
     *
     * <p>The underlying Clojure API only supports shared lookup for
     * path-addressed connections, so the no-argument Java convenience mirrors
     * {@link #createConn()}.
     */
    public static Connection getConn() {
        return createConn();
    }

    /**
     * Returns a shared connection for {@code dir}, opening it if needed.
     */
    public static Connection getConn(String dir) {
        return new Connection(ClojureRuntime.core("get-conn", dir));
    }

    /**
     * Returns a shared connection and updates it with the given raw schema.
     */
    public static Connection getConn(String dir, Map<?, ?> schema) {
        return new Connection(ClojureRuntime.core("get-conn",
                                                 dir,
                                                 DatalevinForms.schemaInput(schema)));
    }

    /**
     * Returns a shared connection and updates it with the given typed schema.
     */
    public static Connection getConn(String dir, Schema schema) {
        return new Connection(ClojureRuntime.core("get-conn",
                                                 dir,
                                                 schema == null ? null : schema.buildForm()));
    }

    /**
     * Returns a shared connection with the given raw schema and options.
     */
    public static Connection getConn(String dir, Map<?, ?> schema, Map<?, ?> opts) {
        return new Connection(ClojureRuntime.core("get-conn",
                                                 dir,
                                                 DatalevinForms.schemaInput(schema),
                                                 DatalevinForms.optionsInput(opts)));
    }

    /**
     * Returns a shared connection with the given typed schema and options.
     */
    public static Connection getConn(String dir, Schema schema, Map<?, ?> opts) {
        return new Connection(ClojureRuntime.core("get-conn",
                                                 dir,
                                                 schema == null ? null : schema.buildForm(),
                                                 DatalevinForms.optionsInput(opts)));
    }

    /**
     * Opens a local KV store rooted at {@code dir}.
     */
    public static KV openKV(String dir) {
        return new KV(ClojureRuntime.core("open-kv", dir));
    }

    /**
     * Opens a local KV store with the given options.
     */
    public static KV openKV(String dir, Map<?, ?> opts) {
        return new KV(ClojureRuntime.core("open-kv", dir, DatalevinForms.optionsInput(opts)));
    }

    /**
     * Opens an explicit KV write transaction.
     */
    public static KVTransaction beginTransaction(KV kv) {
        Objects.requireNonNull(kv, "kv");
        return kv.beginTransaction();
    }

    /** See {@link KV#withReadTransaction}. */
    public static <T> T withReadTransaction(KV kv, Function<KV, T> fn) {
        return kv.withReadTransaction(fn);
    }

    /** See {@link Connection#withReadTransaction}. */
    public static <T> T withReadTransaction(Connection conn,
                                            Function<Connection, T> fn) {
        return conn.withReadTransaction(fn);
    }

    /**
     * Runs {@code fn} inside a single KV write transaction.
     */
    public static <T> T withTransaction(KV kv, Function<KV, T> fn) {
        Objects.requireNonNull(kv, "kv");
        return kv.withTransaction(fn);
    }

    /**
     * Runs {@code fn} inside a single KV write transaction with a timeout in
     * milliseconds.
     */
    public static <T> T withTransaction(KV kv, long timeoutMs, Function<KV, T> fn) {
        Objects.requireNonNull(kv, "kv");
        return kv.withTransaction(timeoutMs, fn);
    }

    /**
     * Runs {@code fn} inside a single KV write transaction with an optional
     * timeout in milliseconds. {@code null} disables the default timeout for
     * this call.
     */
    public static <T> T withTransaction(KV kv, Long timeoutMs, Function<KV, T> fn) {
        Objects.requireNonNull(kv, "kv");
        return kv.withTransaction(timeoutMs, fn);
    }

    /**
     * Sets or clears LMDB environment flags for a KV store.
     */
    public static void setEnvFlags(KV kv, Collection<?> flags, boolean onOff) {
        Objects.requireNonNull(kv, "kv");
        kv.setEnvFlags(flags, onOff);
    }

    /**
     * Returns the LMDB environment flags currently in effect for a KV store.
     */
    public static Set<?> getEnvFlags(KV kv) {
        Objects.requireNonNull(kv, "kv");
        return kv.getEnvFlags();
    }

    /**
     * Runs {@code fn} inside a single Datalog write transaction.
     */
    public static <T> T withTransaction(Connection conn, Function<Connection, T> fn) {
        Objects.requireNonNull(conn, "conn");
        return conn.withTransaction(fn);
    }

    /**
     * Runs {@code fn} inside a single Datalog write transaction with a timeout
     * in milliseconds.
     */
    public static <T> T withTransaction(Connection conn,
                                        long timeoutMs,
                                        Function<Connection, T> fn) {
        Objects.requireNonNull(conn, "conn");
        return conn.withTransaction(timeoutMs, fn);
    }

    /**
     * Runs {@code fn} inside a single Datalog write transaction with an
     * optional timeout in milliseconds. {@code null} disables the default
     * timeout for this call.
     */
    public static <T> T withTransaction(Connection conn,
                                        Long timeoutMs,
                                        Function<Connection, T> fn) {
        Objects.requireNonNull(conn, "conn");
        return conn.withTransaction(timeoutMs, fn);
    }

    /**
     * Aborts the current explicit Datalog transaction.
     */
    public static Object abortTransact(Connection conn) {
        Objects.requireNonNull(conn, "conn");
        return conn.abortTransact();
    }

    /**
     * Returns the default timeout in milliseconds for explicit transactions, or
     * {@code null} when no default timeout is set.
     */
    public static Long explicitTransactionTimeout() {
        return longOrNull(ClojureRuntime.core("explicit-transaction-timeout"));
    }

    /**
     * Sets or clears the default timeout in milliseconds for explicit
     * transactions.
     */
    public static Long explicitTransactionTimeout(Long timeoutMs) {
        return setExplicitTransactionTimeout(timeoutMs);
    }

    /**
     * Sets the default timeout in milliseconds for explicit transactions.
     */
    public static Long setExplicitTransactionTimeout(long timeoutMs) {
        return setExplicitTransactionTimeout(Long.valueOf(timeoutMs));
    }

    /**
     * Sets or clears the default timeout in milliseconds for explicit
     * transactions.
     */
    public static Long setExplicitTransactionTimeout(Long timeoutMs) {
        return longOrNull(ClojureRuntime.core("set-explicit-transaction-timeout!",
                                              timeoutMs));
    }

    /**
     * Creates a batched full-text search index writer for {@code kv}.
     */
    public static SearchIndexWriter searchIndexWriter(KV kv) {
        Objects.requireNonNull(kv, "kv");
        return kv.searchIndexWriter();
    }

    /**
     * Creates a batched full-text search index writer with raw options.
     */
    public static SearchIndexWriter searchIndexWriter(KV kv, Map<?, ?> opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.searchIndexWriter(opts);
    }

    /**
     * Creates a batched full-text search index writer with typed options.
     */
    public static SearchIndexWriter searchIndexWriter(KV kv, RetrievalOptions opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.searchIndexWriter(opts);
    }

    /**
     * Creates a full-text search engine over {@code kv}.
     */
    public static SearchEngine newSearchEngine(KV kv) {
        Objects.requireNonNull(kv, "kv");
        return kv.newSearchEngine();
    }

    /**
     * Creates a full-text search engine with raw options.
     */
    public static SearchEngine newSearchEngine(KV kv, Map<?, ?> opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.newSearchEngine(opts);
    }

    /**
     * Creates a full-text search engine with typed options.
     */
    public static SearchEngine newSearchEngine(KV kv, RetrievalOptions opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.newSearchEngine(opts);
    }

    /**
     * Creates a standalone vector index over {@code kv} with raw options.
     */
    public static VectorIndex newVectorIndex(KV kv, Map<?, ?> opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.newVectorIndex(opts);
    }

    /**
     * Creates a standalone vector index over {@code kv} with typed options.
     */
    public static VectorIndex newVectorIndex(KV kv, RetrievalOptions opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.newVectorIndex(opts);
    }

    /**
     * Rebuilds a full-text search engine from stored raw text.
     */
    public static SearchEngine reIndex(SearchEngine engine) {
        Objects.requireNonNull(engine, "engine");
        return engine.reIndex();
    }

    /**
     * Rebuilds a full-text search engine from stored raw text with raw options.
     */
    public static SearchEngine reIndex(SearchEngine engine, Map<?, ?> opts) {
        Objects.requireNonNull(engine, "engine");
        return engine.reIndex(opts);
    }

    /**
     * Rebuilds a full-text search engine from stored raw text with typed options.
     */
    public static SearchEngine reIndex(SearchEngine engine, RetrievalOptions opts) {
        Objects.requireNonNull(engine, "engine");
        return engine.reIndex(opts);
    }

    /**
     * Rebuilds a standalone vector index with its previous options.
     */
    public static VectorIndex reIndex(VectorIndex index) {
        Objects.requireNonNull(index, "index");
        return index.reIndex();
    }

    /**
     * Rebuilds a standalone vector index with raw options.
     */
    public static VectorIndex reIndex(VectorIndex index, Map<?, ?> opts) {
        Objects.requireNonNull(index, "index");
        return index.reIndex(opts);
    }

    /**
     * Rebuilds a standalone vector index with typed options.
     */
    public static VectorIndex reIndex(VectorIndex index, RetrievalOptions opts) {
        Objects.requireNonNull(index, "index");
        return index.reIndex(opts);
    }

    /**
     * Rebuilds a KV store index and returns the same wrapper.
     */
    public static KV reIndex(KV kv) {
        Objects.requireNonNull(kv, "kv");
        return kv.reIndex();
    }

    /**
     * Rebuilds a KV store index with options and returns the same wrapper.
     */
    public static KV reIndex(KV kv, Map<?, ?> opts) {
        Objects.requireNonNull(kv, "kv");
        return kv.reIndex(opts);
    }

    /**
     * Rebuilds a Datalog database index and returns the same wrapper.
     */
    public static Connection reIndex(Connection conn) {
        Objects.requireNonNull(conn, "conn");
        return conn.reIndex();
    }

    /**
     * Rebuilds a Datalog database index with options and returns the same wrapper.
     */
    public static Connection reIndex(Connection conn, Map<?, ?> opts) {
        Objects.requireNonNull(conn, "conn");
        return conn.reIndex(opts);
    }

    /**
     * Rebuilds a Datalog database index with a raw schema and options.
     */
    public static Connection reIndex(Connection conn, Map<?, ?> schema, Map<?, ?> opts) {
        Objects.requireNonNull(conn, "conn");
        return conn.reIndex(schema, opts);
    }

    /**
     * Rebuilds a Datalog database index with a typed schema and options.
     */
    public static Connection reIndex(Connection conn, Schema schema, Map<?, ?> opts) {
        Objects.requireNonNull(conn, "conn");
        return conn.reIndex(schema, opts);
    }

    /**
     * Opens a remote admin client for the given Datalevin URI.
     */
    public static Client newClient(String uri) {
        return new Client(ClojureRuntime.client("new-client", uri));
    }

    /**
     * Opens a remote admin client for the given Datalevin URI and options.
     */
    public static Client newClient(String uri, Map<?, ?> opts) {
        return new Client(ClojureRuntime.client("new-client",
                                               uri,
                                               DatalevinForms.optionsInput(opts)));
    }

    /**
     * Creates a local llama.cpp text embedder using native defaults.
     */
    public static LlamaEmbedder newLlamaEmbedder(String modelPath) {
        return new LlamaEmbedder(modelPath);
    }

    /**
     * Creates a local llama.cpp text embedder with explicit tuning options.
     */
    public static LlamaEmbedder newLlamaEmbedder(String modelPath,
                                                 int gpuLayers,
                                                 int ctxSize,
                                                 int batchSize,
                                                 int threads) {
        return new LlamaEmbedder(modelPath, gpuLayers, ctxSize, batchSize, threads);
    }

    /**
     * Creates a local llama.cpp text generator using native defaults.
     */
    public static LlamaGenerator newLlamaGenerator(String modelPath) {
        return new LlamaGenerator(modelPath);
    }

    /**
     * Creates a local llama.cpp text generator with explicit tuning options.
     */
    public static LlamaGenerator newLlamaGenerator(String modelPath,
                                                   int gpuLayers,
                                                   int ctxSize,
                                                   int threads) {
        return new LlamaGenerator(modelPath, gpuLayers, ctxSize, threads);
    }

    /**
     * Creates a typed Datalog query builder.
     */
    public static DatalogQuery query() {
        return new DatalogQuery();
    }

    /**
     * Creates a typed transaction builder.
     */
    public static TxData tx() {
        return new TxData();
    }

    /**
     * Creates a typed rules builder for Datalog queries.
     */
    public static Rules rules() {
        return new Rules();
    }

    /**
     * Creates a typed pull selector builder.
     */
    public static PullSelector pull() {
        return new PullSelector();
    }

    /**
     * Creates a typed schema builder.
     */
    public static Schema schema() {
        return new Schema();
    }

    /**
     * Creates a full-text query/default option builder.
     */
    public static RetrievalOptions searchOptions() {
        return RetrievalOptions.search();
    }

    /**
     * Creates a full-text domain option builder.
     */
    public static RetrievalOptions searchDomain() {
        return RetrievalOptions.searchDomain();
    }

    /**
     * Creates a vector index/domain option builder with required dimensions.
     */
    public static RetrievalOptions vectorOptions(long dimensions) {
        return RetrievalOptions.vector(dimensions);
    }

    /**
     * Creates an embedding provider/domain option builder.
     */
    public static RetrievalOptions embeddingOptions() {
        return RetrievalOptions.embedding();
    }

    /**
     * Creates an idoc match option builder.
     */
    public static RetrievalOptions idocOptions() {
        return RetrievalOptions.idoc();
    }

    /**
     * Creates a raw UDF registry handle.
     */
    public static Object createUdfRegistry() {
        return DatalevinInterop.createUdfRegistry();
    }

    /**
     * Creates a typed UDF registry wrapper.
     */
    public static UdfRegistry udfRegistry() {
        return new UdfRegistry(DatalevinInterop.createUdfRegistry());
    }

    /**
     * Creates a query function UDF descriptor.
     */
    public static UdfDescriptor queryUdf(String id) {
        return UdfDescriptor.queryFn(id);
    }

    /**
     * Creates a query predicate UDF descriptor.
     */
    public static UdfDescriptor predicateUdf(String id) {
        return UdfDescriptor.predicate(id);
    }

    /**
     * Creates a transaction function UDF descriptor.
     */
    public static UdfDescriptor txUdf(String id) {
        return UdfDescriptor.txFn(id);
    }

    /**
     * Creates a full-text analyzer UDF descriptor.
     */
    public static UdfDescriptor analyzerUdf(String id) {
        return UdfDescriptor.analyzer(id);
    }

    /**
     * Creates a full-text query analyzer UDF descriptor.
     */
    public static UdfDescriptor queryAnalyzerUdf(String id) {
        return UdfDescriptor.queryAnalyzer(id);
    }

    /**
     * Normalizes a UDF descriptor into the raw Clojure form expected by
     * Datalevin.
     */
    public static Object udfDescriptor(Map<?, ?> descriptor) {
        return DatalevinInterop.udfDescriptor(descriptor);
    }

    /**
     * Normalizes a typed UDF descriptor into the raw Clojure form expected by
     * Datalevin.
     */
    public static Object udfDescriptor(UdfDescriptor descriptor) {
        Objects.requireNonNull(descriptor, "descriptor");
        return descriptor.buildForm();
    }

    /**
     * Creates a typed UDF descriptor for the given kind and id.
     */
    public static UdfDescriptor udfDescriptor(String kind, String id) {
        return UdfDescriptor.of(kind, id);
    }

    /**
     * Registers a Java-backed UDF in a registry.
     */
    public static Object registerUdf(Object registry, Map<?, ?> descriptor, UdfFunction fn) {
        return DatalevinInterop.registerUdf(registry, descriptor, fn);
    }

    /**
     * Unregisters a UDF from a registry.
     */
    public static Object unregisterUdf(Object registry, Map<?, ?> descriptor) {
        return DatalevinInterop.unregisterUdf(registry, descriptor);
    }

    /**
     * Returns whether a descriptor is registered in a registry.
     */
    public static boolean registeredUdf(Object registry, Map<?, ?> descriptor) {
        return DatalevinInterop.registeredUdf(registry, descriptor);
    }

    /**
     * Creates the unbounded range spec {@code [:all]}.
     */
    public static RangeSpec allRange() {
        return RangeSpec.all();
    }

    /**
     * Marks raw EDN text for APIs that accept explicit EDN values.
     */
    public static Object edn(String value) {
        Objects.requireNonNull(value, "value");
        return new EdnLiteral(value);
    }

    /**
     * Reads EDN text into the corresponding JVM/Clojure value.
     */
    public static Object readEdn(String value) {
        Objects.requireNonNull(value, "value");
        return ClojureRuntime.readEdn(value);
    }

    /**
     * Writes a JVM/Clojure value as EDN text.
     */
    public static String writeEdn(Object value) {
        return Edn.render(ClojureCodec.runtimeInput(value));
    }

    /**
     * Marks a keyword value such as {@code :person/name} for APIs that need an
     * EDN keyword rather than a Java string.
     */
    public static Keyword kw(String value) {
        return ClojureCodec.keyword(value);
    }

    /**
     * Marks a symbol value such as {@code person/name} or {@code ?e}.
     */
    public static Symbol sym(String value) {
        Objects.requireNonNull(value, "value");
        return ClojureCodec.symbol(value);
    }

    /**
     * Marks a Datalog variable such as {@code ?e} for query builder positions
     * that accept either variables or literal values.
     */
    public static Symbol var(String value) {
        Objects.requireNonNull(value, "value");
        return ClojureCodec.symbol(value.startsWith("?") ? value : "?" + value);
    }

    /**
     * Creates a Datalevin Datom from entity id, attribute, and value.
     */
    public static Object datom(Object e, Object attr, Object value) {
        return DatalevinForms.datom(e, attr, value);
    }

    /**
     * Creates a Datalevin Datom with an explicit transaction id.
     */
    public static Object datom(Object e, Object attr, Object value, Object tx) {
        return DatalevinForms.datom(e, attr, value, tx);
    }

    /**
     * Creates a Datalevin Datom with an explicit transaction id and assertion
     * flag.
     */
    public static Object datom(Object e, Object attr, Object value, Object tx, Object added) {
        return DatalevinForms.datom(e, attr, value, tx, added);
    }

    /**
     * Returns true if {@code value} is a raw Datom or datom-shaped data.
     */
    public static boolean datomIs(Object value) {
        return DatalevinForms.datomIs(value);
    }

    /**
     * Returns the entity id of a raw Datom or datom-shaped value.
     */
    public static Object datomE(Object datom) {
        return DatalevinForms.datomE(datom);
    }

    /**
     * Returns the attribute of a raw Datom or datom-shaped value.
     */
    public static Object datomA(Object datom) {
        return DatalevinForms.datomA(datom);
    }

    /**
     * Returns the value of a raw Datom or datom-shaped value.
     */
    public static Object datomV(Object datom) {
        return DatalevinForms.datomV(datom);
    }

    /**
     * Returns the transaction id of a raw Datom or datom-shaped value, or null
     * when absent.
     */
    public static Object datomTx(Object datom) {
        return DatalevinForms.datomTx(datom);
    }

    /**
     * Returns the assertion flag of a raw Datom or datom-shaped value, or null
     * when absent.
     */
    public static Object datomAdded(Object datom) {
        return DatalevinForms.datomAdded(datom);
    }

    /**
     * Creates an ordered string-keyed map from alternating key and value pairs.
     */
    public static LinkedHashMap<String, Object> mapOf(Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("mapOf expects an even number of arguments.");
        }

        LinkedHashMap<String, Object> map = new LinkedHashMap<>(keyValues.length / 2);
        for (int i = 0; i < keyValues.length; i += 2) {
            Object key = keyValues[i];
            if (!(key instanceof String s)) {
                throw new IllegalArgumentException("mapOf expects string keys, got: " + key);
            }
            map.put(s, keyValues[i + 1]);
        }
        return map;
    }

    /**
     * Creates an ordered map from alternating key and value pairs.
     */
    public static LinkedHashMap<Object, Object> orderedMap(Object... keyValues) {
        if (keyValues.length % 2 != 0) {
            throw new IllegalArgumentException("orderedMap expects an even number of arguments.");
        }

        LinkedHashMap<Object, Object> map = new LinkedHashMap<>(keyValues.length / 2);
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(keyValues[i], keyValues[i + 1]);
        }
        return map;
    }

    /**
     * Creates a mutable list from the given values.
     */
    public static ArrayList<Object> listOf(Object... values) {
        ArrayList<Object> list = new ArrayList<>(values.length);
        for (Object value : values) {
            list.add(value);
        }
        return list;
    }

    /**
     * Creates a mutable insertion-ordered set from the given values.
     */
    public static LinkedHashSet<Object> setOf(Object... values) {
        LinkedHashSet<Object> set = new LinkedHashSet<>(values.length);
        for (Object value : values) {
            set.add(value);
        }
        return set;
    }

    @SuppressWarnings("unchecked")
    /**
     * Casts a result value to a map.
     */
    public static Map<Object, Object> mapResult(Object value) {
        return (Map<Object, Object>) value;
    }

    @SuppressWarnings("unchecked")
    /**
     * Casts a result value to a list.
     */
    public static List<?> listResult(Object value) {
        return (List<?>) value;
    }

    @SuppressWarnings("unchecked")
    /**
     * Casts a result value to a set.
     */
    public static Set<?> setResult(Object value) {
        return (Set<?>) value;
    }

    private static Connection connFromDatoms(Object datoms, String dir, Object schema, Object opts) {
        Object normalizedDatoms = DatalevinForms.datomsInput(datoms);
        if (opts != null) {
            return new Connection(ClojureRuntime.core("conn-from-datoms",
                                                     normalizedDatoms,
                                                     dir,
                                                     schema,
                                                     opts));
        }
        if (schema != null) {
            return new Connection(ClojureRuntime.core("conn-from-datoms",
                                                     normalizedDatoms,
                                                     dir,
                                                     schema));
        }
        if (dir != null) {
            return new Connection(ClojureRuntime.core("conn-from-datoms", normalizedDatoms, dir));
        }
        return new Connection(ClojureRuntime.core("conn-from-datoms", normalizedDatoms));
    }

    private static Long longOrNull(Object value) {
        if (value == null) {
            return null;
        }
        return Long.valueOf(((Number) value).longValue());
    }
}
