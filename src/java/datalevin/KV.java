package datalevin;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Handle for a local key-value store.
 *
 * <p>Use instances with try-with-resources when you own the handle lifecycle.
 * Methods in this class expose common DBI operations and range lookups.
 */
public class KV extends HandleResource {

    KV(Object kv) {
        this(kv, true);
    }

    KV(Object kv, boolean owned) {
        super(kv,
              owned ? resource -> ClojureRuntime.core("close-kv", resource)
                      : resource -> {
                      },
              "kv",
              "kv");
    }

    /**
     * Returns whether this handle has been closed.
     */
    public boolean closed() {
        return isReleased() || ClojureCodec.javaBoolean(ClojureRuntime.core("closed-kv?", resource()));
    }

    /**
     * Returns the root directory backing this KV store.
     */
    public String dir() {
        return ClojureCodec.javaString(ClojureRuntime.core("dir", resource()));
    }

    /**
     * Registers a custom type and returns its namespaced keyword name.
     * Use the registered name in DBI {@code :key-type}/{@code :value-type}
     * options and {@link KVType#of(String)} operation arguments.
     */
    public Object registerType(String typeName, Map<?, ?> definition) {
        return DatalevinInterop.registerType(resource(), typeName, definition);
    }

    /**
     * Opens a regular DBI with default options.
     */
    public void openDbi(String dbiName) {
        ClojureRuntime.core("open-dbi", resource(), dbiName);
    }

    /**
     * Opens a regular DBI with explicit options.
     */
    public void openDbi(String dbiName, Map<?, ?> opts) {
        ClojureRuntime.core("open-dbi", resource(), dbiName, DatalevinForms.optionsInput(opts));
    }

    /**
     * Opens a list DBI with default options.
     */
    public void openListDbi(String listName) {
        ClojureRuntime.core("open-list-dbi", resource(), listName);
    }

    /**
     * Opens a list DBI with explicit options.
     */
    public void openListDbi(String listName, Map<?, ?> opts) {
        ClojureRuntime.core("open-list-dbi", resource(), listName, DatalevinForms.optionsInput(opts));
    }

    /**
     * Opens an explicit KV write transaction.
     */
    public KVTransaction beginTransaction() {
        return KVTransaction.begin(this);
    }

    /**
     * Atomically replaces one embedded value using {@code fn}; a missing key
     * supplies {@code null}. Types default to {@code :data}. The function must
     * be free of side effects because an update may retry.
     */
    public Object update(String dbi, Object key, Function<Object, ?> fn) {
        return update(dbi, key, fn, KVType.DATA, KVType.DATA);
    }

    /** Atomically updates one embedded value with explicit key and value types. */
    public Object update(String dbi, Object key, Function<Object, ?> fn, Object kType, Object vType) {
        Objects.requireNonNull(fn, "fn");
        return DatalevinInterop.keyValueUpdate(resource(), dbi, key,
                                               args -> fn.apply(args.get(0)), kType, vType, List.of());
    }

    /** Atomically updates one embedded value using the old value and extra arguments. */
    public Object update(String dbi, Object key, UdfFunction fn,
                          Object kType, Object vType, List<?> args) {
        return DatalevinInterop.keyValueUpdate(resource(), dbi, key, fn, kType, vType, args);
    }

    /** Atomically updates a local or remote value using restricted Clojure function source. */
    public Object update(String dbi, Object key, String source) {
        return update(dbi, key, source, KVType.DATA, KVType.DATA);
    }

    /**
     * Atomically updates a local or remote value using restricted Clojure
     * function source, explicit types, and optional extra arguments.
     * Returns {@code :transacted}; exceptions or invalid results abort the update.
     */
    public Object update(String dbi, Object key, String source,
                          Object kType, Object vType, Object... args) {
        return DatalevinInterop.keyValueUpdateSource(resource(), dbi, key, source,
                                                     kType, vType, java.util.Arrays.asList(args));
    }

    /**
     * Reads one embedded snapshot on the calling thread. Nested reads
     * reuse it. Finish consuming cursors before the callback exits.
     * Remote stores are unsupported.
     */
    public <T> T withReadTransaction(Function<KV, T> fn) {
        Objects.requireNonNull(fn, "fn");
        return ClojureFns.readTransaction(resource(),
                view -> fn.apply(new KV(view, false)));
    }

    /**
     * Runs {@code fn} inside a single KV write transaction.
     */
    @SuppressWarnings("unchecked")
    public <T> T withTransaction(Function<KV, T> fn) {
        Objects.requireNonNull(fn, "fn");
        Function<Object, Object> wrapped = rawKv -> fn.apply(new KV(rawKv, false));
        return (T) ClojureRuntime.core("with-transaction-kv-fn", resource(), wrapped);
    }

    /**
     * Runs {@code fn} inside a single KV write transaction with a timeout in
     * milliseconds.
     */
    @SuppressWarnings("unchecked")
    public <T> T withTransaction(long timeoutMs, Function<KV, T> fn) {
        return withTransaction(Long.valueOf(timeoutMs), fn);
    }

    /**
     * Runs {@code fn} inside a single KV write transaction with an optional
     * timeout in milliseconds. {@code null} disables the default timeout for
     * this call.
     */
    @SuppressWarnings("unchecked")
    public <T> T withTransaction(Long timeoutMs, Function<KV, T> fn) {
        Objects.requireNonNull(fn, "fn");
        Function<Object, Object> wrapped = rawKv -> fn.apply(new KV(rawKv, false));
        return (T) ClojureRuntime.core("with-transaction-kv-fn",
                                       resource(),
                                       timeoutMs,
                                       wrapped);
    }

    /**
     * Creates a full-text search engine over this KV store.
     */
    public SearchEngine newSearchEngine() {
        Object opts = DatalevinForms.optionsInput(Map.of());
        return new SearchEngine(ClojureRuntime.core("new-search-engine", resource(), opts), opts);
    }

    /**
     * Creates a full-text search engine with raw options.
     */
    public SearchEngine newSearchEngine(Map<?, ?> opts) {
        if (opts == null) {
            return newSearchEngine();
        }
        Object optsForm = DatalevinForms.optionsInput(opts);
        return new SearchEngine(ClojureRuntime.core("new-search-engine",
                                                    resource(),
                                                    optsForm),
                                optsForm);
    }

    /**
     * Creates a full-text search engine with typed options.
     */
    public SearchEngine newSearchEngine(RetrievalOptions opts) {
        if (opts == null) {
            return newSearchEngine();
        }
        Object optsForm = opts.buildForm();
        return new SearchEngine(ClojureRuntime.core("new-search-engine", resource(), optsForm), optsForm);
    }

    /**
     * Creates a standalone vector index over this KV store with raw options.
     */
    public VectorIndex newVectorIndex(Map<?, ?> opts) {
        Object optsForm = DatalevinForms.optionsInput(Objects.requireNonNull(opts, "opts"));
        return new VectorIndex(ClojureRuntime.core("new-vector-index", resource(), optsForm), optsForm);
    }

    /**
     * Creates a standalone vector index over this KV store with typed options.
     */
    public VectorIndex newVectorIndex(RetrievalOptions opts) {
        Objects.requireNonNull(opts, "opts");
        Object optsForm = opts.buildForm();
        return new VectorIndex(ClojureRuntime.core("new-vector-index", resource(), optsForm), optsForm);
    }

    /**
     * Creates a batched full-text search index writer over this KV store.
     */
    public SearchIndexWriter searchIndexWriter() {
        return new SearchIndexWriter(ClojureRuntime.core("search-index-writer", resource()));
    }

    /**
     * Creates a batched full-text search index writer with raw options.
     */
    public SearchIndexWriter searchIndexWriter(Map<?, ?> opts) {
        if (opts == null) {
            return searchIndexWriter();
        }
        return new SearchIndexWriter(ClojureRuntime.core("search-index-writer",
                                                        resource(),
                                                        DatalevinForms.optionsInput(opts)));
    }

    /**
     * Creates a batched full-text search index writer with typed options.
     */
    public SearchIndexWriter searchIndexWriter(RetrievalOptions opts) {
        if (opts == null) {
            return searchIndexWriter();
        }
        return new SearchIndexWriter(ClojureRuntime.core("search-index-writer",
                                                        resource(),
                                                        opts.buildForm()));
    }

    /**
     * Adds values to the list associated with {@code key}.
     */
    public void putListItems(String listName, Object key, Object values, String kType, String vType) {
        putListItemsInternal(listName, key, values, kType, vType);
    }

    /**
     * Adds values to the list associated with {@code key}.
     */
    public void putListItems(String listName, Object key, Object values, KVType kType, KVType vType) {
        putListItemsInternal(listName, key, values, kType, vType);
    }

    /**
     * Deletes the entire list associated with {@code key}.
     */
    public void delListItems(String listName, Object key, String kType) {
        delListItemsInternal(listName, key, kType);
    }

    /**
     * Deletes the entire list associated with {@code key}.
     */
    public void deleteListItems(String listName, Object key, String kType) {
        delListItems(listName, key, kType);
    }

    /**
     * Deletes the entire list associated with {@code key}.
     */
    public void delListItems(String listName, Object key, KVType kType) {
        delListItemsInternal(listName, key, kType);
    }

    /**
     * Deletes the entire list associated with {@code key}.
     */
    public void deleteListItems(String listName, Object key, KVType kType) {
        delListItems(listName, key, kType);
    }

    /**
     * Deletes the provided values from the list associated with {@code key}.
     */
    public void delListItems(String listName, Object key, Object values, String kType, String vType) {
        delListItemsInternal(listName, key, values, kType, vType);
    }

    /**
     * Deletes the provided values from the list associated with {@code key}.
     */
    public void deleteListItems(String listName, Object key, Object values, String kType, String vType) {
        delListItems(listName, key, values, kType, vType);
    }

    /**
     * Deletes the provided values from the list associated with {@code key}.
     */
    public void delListItems(String listName, Object key, Object values, KVType kType, KVType vType) {
        delListItemsInternal(listName, key, values, kType, vType);
    }

    /**
     * Deletes the provided values from the list associated with {@code key}.
     */
    public void deleteListItems(String listName, Object key, Object values, KVType kType, KVType vType) {
        delListItems(listName, key, values, kType, vType);
    }

    /**
     * Returns the values in the list associated with {@code key}.
     */
    public List<?> getList(String listName, Object key, String kType, String vType) {
        return getListInternal(listName, key, kType, vType);
    }

    /**
     * Returns the values in the list associated with {@code key}.
     */
    public List<?> getList(String listName, Object key, KVType kType, KVType vType) {
        return getListInternal(listName, key, kType, vType);
    }

    /**
     * Returns the values in the list associated with {@code key}, paged in memory.
     */
    public List<?> getList(String listName,
                           Object key,
                           String kType,
                           String vType,
                           Integer limit,
                           Integer offset) {
        return page(getList(listName, key, kType, vType), limit, offset);
    }

    /**
     * Returns the values in the list associated with {@code key}, paged in memory.
     */
    public List<?> getList(String listName,
                           Object key,
                           KVType kType,
                           KVType vType,
                           Integer limit,
                           Integer offset) {
        return page(getList(listName, key, kType, vType), limit, offset);
    }

    /**
     * Visits the values in the list associated with {@code key}.
     */
    public void visitList(String listName,
                          Consumer<Object> visitor,
                          Object key,
                          String kType,
                          String vType) {
        visitListInternal(listName, visitor, key, kType, vType);
    }

    /**
     * Visits the values in the list associated with {@code key}.
     */
    public void visitList(String listName,
                          Consumer<Object> visitor,
                          Object key,
                          KVType kType,
                          KVType vType) {
        visitListInternal(listName, visitor, key, kType, vType);
    }

    /**
     * Visits the raw value buffers in the list associated with {@code key}.
     *
     * <p>Decode or copy the supplied buffer during the callback.
     */
    public void visitListRaw(String listName,
                             Consumer<RawBuffer> visitor,
                             Object key,
                             String kType) {
        visitListRawInternal(listName, visitor, key, kType);
    }

    /**
     * Visits the raw value buffers in the list associated with {@code key}.
     *
     * <p>Decode or copy the supplied buffer during the callback.
     */
    public void visitListRaw(String listName,
                             Consumer<RawBuffer> visitor,
                             Object key,
                             KVType kType) {
        visitListRawInternal(listName, visitor, key, kType);
    }

    /**
     * Returns the number of items in the list associated with {@code key}.
     */
    public long listCount(String listName, Object key, String kType) {
        return listCountInternal(listName, key, kType);
    }

    /**
     * Returns the number of items in the list associated with {@code key}.
     */
    public long listCount(String listName, Object key, KVType kType) {
        return listCountInternal(listName, key, kType);
    }

    /**
     * Returns whether {@code value} is in the list associated with {@code key}.
     */
    public boolean inList(String listName, Object key, Object value, String kType, String vType) {
        return inListInternal(listName, key, value, kType, vType);
    }

    /**
     * Returns whether {@code value} is in the list associated with {@code key}.
     */
    public boolean inList(String listName, Object key, Object value, KVType kType, KVType vType) {
        return inListInternal(listName, key, value, kType, vType);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges.
     */
    public List<?> listRange(String listName,
                             List<?> kRange,
                             String kType,
                             List<?> vRange,
                             String vType,
                             Integer limit,
                             Integer offset) {
        return listRangeInternal(listName, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges.
     */
    public List<?> listRange(String listName,
                             RangeSpec kRange,
                             String kType,
                             RangeSpec vRange,
                             String vType,
                             Integer limit,
                             Integer offset) {
        return listRangeInternal(listName, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges.
     */
    public List<?> listRange(String listName,
                             List<?> kRange,
                             KVType kType,
                             List<?> vRange,
                             KVType vType,
                             Integer limit,
                             Integer offset) {
        return listRangeInternal(listName, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges.
     */
    public List<?> listRange(String listName,
                             RangeSpec kRange,
                             KVType kType,
                             RangeSpec vRange,
                             KVType vType,
                             Integer limit,
                             Integer offset) {
        return listRangeInternal(listName, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns the approximate number of list-backed key-values in the given key range.
     *
     * <p>This count ignores the value-range boundary.
     */
    public long listRangeCount(String listName, List<?> kRange, String kType) {
        return listRangeCountInternal(listName, kRange, kType);
    }

    /**
     * Returns the approximate number of list-backed key-values in the given key range.
     *
     * <p>This count ignores the value-range boundary.
     */
    public long listRangeCount(String listName, RangeSpec kRange, String kType) {
        return listRangeCountInternal(listName, kRange, kType);
    }

    /**
     * Returns the approximate number of list-backed key-values in the given key range.
     *
     * <p>This count ignores the value-range boundary.
     */
    public long listRangeCount(String listName, List<?> kRange, KVType kType) {
        return listRangeCountInternal(listName, kRange, kType);
    }

    /**
     * Returns the approximate number of list-backed key-values in the given key range.
     *
     * <p>This count ignores the value-range boundary.
     */
    public long listRangeCount(String listName, RangeSpec kRange, KVType kType) {
        return listRangeCountInternal(listName, kRange, kType);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges that satisfy {@code predicate}.
     */
    public List<?> listRangeFilter(String listName,
                                   BiPredicate<Object, Object> predicate,
                                   List<?> kRange,
                                   String kType,
                                   List<?> vRange,
                                   String vType,
                                   Integer limit,
                                   Integer offset) {
        return listRangeFilterInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges that satisfy {@code predicate}.
     */
    public List<?> listRangeFilter(String listName,
                                   BiPredicate<Object, Object> predicate,
                                   RangeSpec kRange,
                                   String kType,
                                   RangeSpec vRange,
                                   String vType,
                                   Integer limit,
                                   Integer offset) {
        return listRangeFilterInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges that satisfy {@code predicate}.
     */
    public List<?> listRangeFilter(String listName,
                                   BiPredicate<Object, Object> predicate,
                                   List<?> kRange,
                                   KVType kType,
                                   List<?> vRange,
                                   KVType vType,
                                   Integer limit,
                                   Integer offset) {
        return listRangeFilterInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns list-backed key-value pairs in the given key and value ranges that satisfy {@code predicate}.
     */
    public List<?> listRangeFilter(String listName,
                                   BiPredicate<Object, Object> predicate,
                                   RangeSpec kRange,
                                   KVType kType,
                                   RangeSpec vRange,
                                   KVType vType,
                                   Integer limit,
                                   Integer offset) {
        return listRangeFilterInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns decoded list-backed key-value pairs whose raw key/value satisfies {@code predicate}.
     */
    public List<?> listRangeFilterRaw(String listName,
                                      Predicate<RawKV> predicate,
                                      List<?> kRange,
                                      String kType,
                                      List<?> vRange,
                                      String vType,
                                      Integer limit,
                                      Integer offset) {
        return listRangeFilterRawInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns decoded list-backed key-value pairs whose raw key/value satisfies {@code predicate}.
     */
    public List<?> listRangeFilterRaw(String listName,
                                      Predicate<RawKV> predicate,
                                      RangeSpec kRange,
                                      String kType,
                                      RangeSpec vRange,
                                      String vType,
                                      Integer limit,
                                      Integer offset) {
        return listRangeFilterRawInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns decoded list-backed key-value pairs whose raw key/value satisfies {@code predicate}.
     */
    public List<?> listRangeFilterRaw(String listName,
                                      Predicate<RawKV> predicate,
                                      List<?> kRange,
                                      KVType kType,
                                      List<?> vRange,
                                      KVType vType,
                                      Integer limit,
                                      Integer offset) {
        return listRangeFilterRawInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns decoded list-backed key-value pairs whose raw key/value satisfies {@code predicate}.
     */
    public List<?> listRangeFilterRaw(String listName,
                                      Predicate<RawKV> predicate,
                                      RangeSpec kRange,
                                      KVType kType,
                                      RangeSpec vRange,
                                      KVType vType,
                                      Integer limit,
                                      Integer offset) {
        return listRangeFilterRawInternal(listName, predicate, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns the truthy results of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public List<?> listRangeKeep(String listName,
                                 BiFunction<Object, Object, ?> fn,
                                 List<?> kRange,
                                 String kType,
                                 List<?> vRange,
                                 String vType,
                                 Integer limit,
                                 Integer offset) {
        return listRangeKeepInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns the truthy results of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public List<?> listRangeKeep(String listName,
                                 BiFunction<Object, Object, ?> fn,
                                 RangeSpec kRange,
                                 String kType,
                                 RangeSpec vRange,
                                 String vType,
                                 Integer limit,
                                 Integer offset) {
        return listRangeKeepInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns the truthy results of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public List<?> listRangeKeep(String listName,
                                 BiFunction<Object, Object, ?> fn,
                                 List<?> kRange,
                                 KVType kType,
                                 List<?> vRange,
                                 KVType vType,
                                 Integer limit,
                                 Integer offset) {
        return listRangeKeepInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns the truthy results of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public List<?> listRangeKeep(String listName,
                                 BiFunction<Object, Object, ?> fn,
                                 RangeSpec kRange,
                                 KVType kType,
                                 RangeSpec vRange,
                                 KVType vType,
                                 Integer limit,
                                 Integer offset) {
        return listRangeKeepInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns truthy results of applying {@code fn} to raw list-backed key-values.
     */
    public List<?> listRangeKeepRaw(String listName,
                                    Function<RawKV, ?> fn,
                                    List<?> kRange,
                                    String kType,
                                    List<?> vRange,
                                    String vType,
                                    Integer limit,
                                    Integer offset) {
        return listRangeKeepRawInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns truthy results of applying {@code fn} to raw list-backed key-values.
     */
    public List<?> listRangeKeepRaw(String listName,
                                    Function<RawKV, ?> fn,
                                    RangeSpec kRange,
                                    String kType,
                                    RangeSpec vRange,
                                    String vType,
                                    Integer limit,
                                    Integer offset) {
        return listRangeKeepRawInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns truthy results of applying {@code fn} to raw list-backed key-values.
     */
    public List<?> listRangeKeepRaw(String listName,
                                    Function<RawKV, ?> fn,
                                    List<?> kRange,
                                    KVType kType,
                                    List<?> vRange,
                                    KVType vType,
                                    Integer limit,
                                    Integer offset) {
        return listRangeKeepRawInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns truthy results of applying {@code fn} to raw list-backed key-values.
     */
    public List<?> listRangeKeepRaw(String listName,
                                    Function<RawKV, ?> fn,
                                    RangeSpec kRange,
                                    KVType kType,
                                    RangeSpec vRange,
                                    KVType vType,
                                    Integer limit,
                                    Integer offset) {
        return listRangeKeepRawInternal(listName, fn, kRange, kType, vRange, vType, limit, offset);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public Object listRangeSome(String listName,
                                BiFunction<Object, Object, ?> fn,
                                List<?> kRange,
                                String kType,
                                List<?> vRange,
                                String vType) {
        return listRangeSomeInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public Object listRangeSome(String listName,
                                BiFunction<Object, Object, ?> fn,
                                RangeSpec kRange,
                                String kType,
                                RangeSpec vRange,
                                String vType) {
        return listRangeSomeInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public Object listRangeSome(String listName,
                                BiFunction<Object, Object, ?> fn,
                                List<?> kRange,
                                KVType kType,
                                List<?> vRange,
                                KVType vType) {
        return listRangeSomeInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to list-backed key-values in the given ranges.
     */
    public Object listRangeSome(String listName,
                                BiFunction<Object, Object, ?> fn,
                                RangeSpec kRange,
                                KVType kType,
                                RangeSpec vRange,
                                KVType vType) {
        return listRangeSomeInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to raw list-backed key-values.
     */
    public Object listRangeSomeRaw(String listName,
                                   Function<RawKV, ?> fn,
                                   List<?> kRange,
                                   String kType,
                                   List<?> vRange,
                                   String vType) {
        return listRangeSomeRawInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to raw list-backed key-values.
     */
    public Object listRangeSomeRaw(String listName,
                                   Function<RawKV, ?> fn,
                                   RangeSpec kRange,
                                   String kType,
                                   RangeSpec vRange,
                                   String vType) {
        return listRangeSomeRawInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to raw list-backed key-values.
     */
    public Object listRangeSomeRaw(String listName,
                                   Function<RawKV, ?> fn,
                                   List<?> kRange,
                                   KVType kType,
                                   List<?> vRange,
                                   KVType vType) {
        return listRangeSomeRawInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first truthy result of applying {@code fn} to raw list-backed key-values.
     */
    public Object listRangeSomeRaw(String listName,
                                   Function<RawKV, ?> fn,
                                   RangeSpec kRange,
                                   KVType kType,
                                   RangeSpec vRange,
                                   KVType vType) {
        return listRangeSomeRawInternal(listName, fn, kRange, kType, vRange, vType);
    }

    /**
     * Returns the number of list-backed key-values in the given ranges that satisfy {@code predicate}.
     */
    public long listRangeFilterCount(String listName,
                                     BiPredicate<Object, Object> predicate,
                                     List<?> kRange,
                                     String kType,
                                     List<?> vRange,
                                     String vType) {
        return listRangeFilterCountInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the number of list-backed key-values in the given ranges that satisfy {@code predicate}.
     */
    public long listRangeFilterCount(String listName,
                                     BiPredicate<Object, Object> predicate,
                                     RangeSpec kRange,
                                     String kType,
                                     RangeSpec vRange,
                                     String vType) {
        return listRangeFilterCountInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the number of list-backed key-values in the given ranges that satisfy {@code predicate}.
     */
    public long listRangeFilterCount(String listName,
                                     BiPredicate<Object, Object> predicate,
                                     List<?> kRange,
                                     KVType kType,
                                     List<?> vRange,
                                     KVType vType) {
        return listRangeFilterCountInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the number of list-backed key-values in the given ranges that satisfy {@code predicate}.
     */
    public long listRangeFilterCount(String listName,
                                     BiPredicate<Object, Object> predicate,
                                     RangeSpec kRange,
                                     KVType kType,
                                     RangeSpec vRange,
                                     KVType vType) {
        return listRangeFilterCountInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the count of raw list-backed key-values that satisfy {@code predicate}.
     */
    public long listRangeFilterCountRaw(String listName,
                                        Predicate<RawKV> predicate,
                                        List<?> kRange,
                                        String kType,
                                        List<?> vRange,
                                        String vType) {
        return listRangeFilterCountRawInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the count of raw list-backed key-values that satisfy {@code predicate}.
     */
    public long listRangeFilterCountRaw(String listName,
                                        Predicate<RawKV> predicate,
                                        RangeSpec kRange,
                                        String kType,
                                        RangeSpec vRange,
                                        String vType) {
        return listRangeFilterCountRawInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the count of raw list-backed key-values that satisfy {@code predicate}.
     */
    public long listRangeFilterCountRaw(String listName,
                                        Predicate<RawKV> predicate,
                                        List<?> kRange,
                                        KVType kType,
                                        List<?> vRange,
                                        KVType vType) {
        return listRangeFilterCountRawInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Returns the count of raw list-backed key-values that satisfy {@code predicate}.
     */
    public long listRangeFilterCountRaw(String listName,
                                        Predicate<RawKV> predicate,
                                        RangeSpec kRange,
                                        KVType kType,
                                        RangeSpec vRange,
                                        KVType vType) {
        return listRangeFilterCountRawInternal(listName, predicate, kRange, kType, vRange, vType);
    }

    /**
     * Visits list-backed key-values in the given ranges.
     */
    public void visitListRange(String listName,
                               BiConsumer<Object, Object> visitor,
                               List<?> kRange,
                               String kType,
                               List<?> vRange,
                               String vType) {
        visitListRangeInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits list-backed key-values in the given ranges.
     */
    public void visitListRange(String listName,
                               BiConsumer<Object, Object> visitor,
                               RangeSpec kRange,
                               String kType,
                               RangeSpec vRange,
                               String vType) {
        visitListRangeInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits list-backed key-values in the given ranges.
     */
    public void visitListRange(String listName,
                               BiConsumer<Object, Object> visitor,
                               List<?> kRange,
                               KVType kType,
                               List<?> vRange,
                               KVType vType) {
        visitListRangeInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits list-backed key-values in the given ranges.
     */
    public void visitListRange(String listName,
                               BiConsumer<Object, Object> visitor,
                               RangeSpec kRange,
                               KVType kType,
                               RangeSpec vRange,
                               KVType vType) {
        visitListRangeInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits raw list-backed key-values in the given ranges.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitListRangeRaw(String listName,
                                  Consumer<RawKV> visitor,
                                  List<?> kRange,
                                  String kType,
                                  List<?> vRange,
                                  String vType) {
        visitListRangeRawInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits raw list-backed key-values in the given ranges.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitListRangeRaw(String listName,
                                  Consumer<RawKV> visitor,
                                  RangeSpec kRange,
                                  String kType,
                                  RangeSpec vRange,
                                  String vType) {
        visitListRangeRawInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits raw list-backed key-values in the given ranges.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitListRangeRaw(String listName,
                                  Consumer<RawKV> visitor,
                                  List<?> kRange,
                                  KVType kType,
                                  List<?> vRange,
                                  KVType vType) {
        visitListRangeRawInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Visits raw list-backed key-values in the given ranges.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitListRangeRaw(String listName,
                                  Consumer<RawKV> visitor,
                                  RangeSpec kRange,
                                  KVType kType,
                                  RangeSpec vRange,
                                  KVType vType) {
        visitListRangeRawInternal(listName, visitor, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first list-backed key-value in the given key and value ranges.
     */
    public Object listRangeFirst(String listName,
                                 List<?> kRange,
                                 String kType,
                                 List<?> vRange,
                                 String vType) {
        return listRangeFirstInternal(listName, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first list-backed key-value in the given key and value ranges.
     */
    public Object listRangeFirst(String listName,
                                 RangeSpec kRange,
                                 String kType,
                                 RangeSpec vRange,
                                 String vType) {
        return listRangeFirstInternal(listName, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first list-backed key-value in the given key and value ranges.
     */
    public Object listRangeFirst(String listName,
                                 List<?> kRange,
                                 KVType kType,
                                 List<?> vRange,
                                 KVType vType) {
        return listRangeFirstInternal(listName, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first list-backed key-value in the given key and value ranges.
     */
    public Object listRangeFirst(String listName,
                                 RangeSpec kRange,
                                 KVType kType,
                                 RangeSpec vRange,
                                 KVType vType) {
        return listRangeFirstInternal(listName, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first {@code n} list-backed key-values in the given key and value ranges.
     */
    public List<?> listRangeFirstN(String listName,
                                   long n,
                                   List<?> kRange,
                                   String kType,
                                   List<?> vRange,
                                   String vType) {
        return listRangeFirstNInternal(listName, n, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first {@code n} list-backed key-values in the given key and value ranges.
     */
    public List<?> listRangeFirstN(String listName,
                                   long n,
                                   RangeSpec kRange,
                                   String kType,
                                   RangeSpec vRange,
                                   String vType) {
        return listRangeFirstNInternal(listName, n, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first {@code n} list-backed key-values in the given key and value ranges.
     */
    public List<?> listRangeFirstN(String listName,
                                   long n,
                                   List<?> kRange,
                                   KVType kType,
                                   List<?> vRange,
                                   KVType vType) {
        return listRangeFirstNInternal(listName, n, kRange, kType, vRange, vType);
    }

    /**
     * Returns the first {@code n} list-backed key-values in the given key and value ranges.
     */
    public List<?> listRangeFirstN(String listName,
                                   long n,
                                   RangeSpec kRange,
                                   KVType kType,
                                   RangeSpec vRange,
                                   KVType vType) {
        return listRangeFirstNInternal(listName, n, kRange, kType, vRange, vType);
    }

    /**
     * Returns the total number of list items in the given key range.
     */
    public long keyRangeListCount(String listName, List<?> kRange, String kType) {
        return keyRangeListCountInternal(listName, kRange, kType);
    }

    /**
     * Returns the total number of list items in the given key range.
     */
    public long keyRangeListCount(String listName, RangeSpec kRange, String kType) {
        return keyRangeListCountInternal(listName, kRange, kType);
    }

    /**
     * Returns the total number of list items in the given key range.
     */
    public long keyRangeListCount(String listName, List<?> kRange, KVType kType) {
        return keyRangeListCountInternal(listName, kRange, kType);
    }

    /**
     * Returns the total number of list items in the given key range.
     */
    public long keyRangeListCount(String listName, RangeSpec kRange, KVType kType) {
        return keyRangeListCountInternal(listName, kRange, kType);
    }

    /**
     * Clears all entries from the named DBI.
     */
    public void clearDbi(String dbiName) {
        ClojureRuntime.core("clear-dbi", resource(), dbiName);
    }

    /**
     * Drops the named DBI.
     */
    public void dropDbi(String dbiName) {
        ClojureRuntime.core("drop-dbi", resource(), dbiName);
    }

    /**
     * Lists all DBIs in the store.
     */
    public List<?> listDbis() {
        return ResultSupport.sequence(ClojureRuntime.core("list-dbis", resource()));
    }

    /**
     * Returns environment statistics.
     */
    public Map<?, ?> stat() {
        return (Map<?, ?>) ClojureRuntime.core("stat", resource());
    }

    /**
     * Returns statistics for the named DBI.
     */
    public Map<?, ?> stat(String dbiName) {
        return (Map<?, ?>) ClojureRuntime.core("stat", resource(), dbiName);
    }

    /**
     * Copies this KV store to {@code dest}.
     */
    public void copy(String dest) {
        ClojureRuntime.core("copy", resource(), dest);
    }

    /**
     * Copies this KV store to {@code dest}, optionally compacting pages.
     */
    public void copy(String dest, boolean compact) {
        ClojureRuntime.core("copy", resource(), dest, compact);
    }

    /**
     * Returns the number of entries in the named DBI.
     */
    public long entries(String dbiName) {
        return ClojureCodec.javaLong(ClojureRuntime.core("entries", resource(), dbiName));
    }

    /**
     * Applies KV transactions with default type inference.
     */
    public Object transact(Object txs) {
        return ClojureRuntime.core("transact-kv",
                                  resource(),
                                  DatalevinForms.kvTxsInput(txs));
    }

    /**
     * Applies KV transactions against the named DBI.
     */
    public Object transact(String dbiName, Object txs) {
        return ClojureRuntime.core("transact-kv",
                                  resource(),
                                  dbiName,
                                  DatalevinForms.kvTxsInput(txs));
    }

    /**
     * Applies KV transactions with an explicit key type.
     */
    public Object transact(String dbiName, Object txs, String kType) {
        return transactInternal(dbiName, txs, kType, null);
    }

    /**
     * Applies KV transactions with an explicit key type.
     */
    public Object transact(String dbiName, Object txs, KVType kType) {
        return transactInternal(dbiName, txs, kType, null);
    }

    /**
     * Applies KV transactions with explicit key and value types.
     */
    public Object transact(String dbiName, Object txs, String kType, String vType) {
        return transactInternal(dbiName, txs, kType, vType);
    }

    /**
     * Applies KV transactions with explicit key and value types.
     */
    public Object transact(String dbiName, Object txs, KVType kType, KVType vType) {
        return transactInternal(dbiName, txs, kType, vType);
    }

    /**
     * Prepares a reusable point read with default data types.
     */
    public PreparedRead prepareGetValue(String dbi) {
        return Datalevin.prepareGetValue(this, dbi);
    }

    /** Prepares a point read with an explicit key type. */
    public PreparedRead prepareGetValue(String dbi, Object kType) {
        return Datalevin.prepareGetValue(this, dbi, kType);
    }

    /** Prepares a point read with explicit key and value types. */
    public PreparedRead prepareGetValue(String dbi, Object kType, Object vType) {
        return Datalevin.prepareGetValue(this, dbi, kType, vType);
    }

    /** Prepares a point read, optionally including the key in the result. */
    public PreparedRead prepareGetValue(String dbi, Object kType, Object vType, boolean ignoreKey) {
        return Datalevin.prepareGetValue(this, dbi, kType, vType, ignoreKey);
    }

    /** Returns the value for a key from the named DBI. */
    public Object getValue(String dbi, Object key) {
        return ClojureRuntime.core("get-value",
                                  resource(),
                                  dbi,
                                  ClojureCodec.runtimeInput(key));
    }

    /**
     * Returns the value for {@code key} from the named DBI with explicit types.
     */
    public Object getValue(String dbi, Object key, String kType, String vType, boolean ignoreKey) {
        return getValueInternal(dbi, key, kType, vType, ignoreKey);
    }

    /**
     * Returns the value for {@code key} from the named DBI with explicit types.
     */
    public Object getValue(String dbi, Object key, KVType kType, KVType vType, boolean ignoreKey) {
        return getValueInternal(dbi, key, kType, vType, ignoreKey);
    }

    /**
     * Returns the sorted rank of {@code key}, or {@code null} when absent.
     */
    public Long getRank(String dbi, Object key) {
        return ClojureCodec.javaNullableLong(ClojureRuntime.core("get-rank",
                                                                 resource(),
                                                                 dbi,
                                                                 ClojureCodec.runtimeInput(key)));
    }

    /**
     * Returns the sorted rank of {@code key} with an explicit key type.
     */
    public Long getRank(String dbi, Object key, String kType) {
        return getRankInternal(dbi, key, kType);
    }

    /**
     * Returns the sorted rank of {@code key} with an explicit key type.
     */
    public Long getRank(String dbi, Object key, KVType kType) {
        return getRankInternal(dbi, key, kType);
    }

    /**
     * Returns the entry at the given rank.
     */
    public Object getByRank(String dbi, long rank) {
        return ClojureRuntime.core("get-by-rank", resource(), dbi, rank);
    }

    /**
     * Returns the entry at the given rank with explicit types.
     */
    public Object getByRank(String dbi, long rank, String kType, String vType, boolean ignoreKey) {
        return getByRankInternal(dbi, rank, kType, vType, ignoreKey);
    }

    /**
     * Returns the entry at the given rank with explicit types.
     */
    public Object getByRank(String dbi, long rank, KVType kType, KVType vType, boolean ignoreKey) {
        return getByRankInternal(dbi, rank, kType, vType, ignoreKey);
    }

    /**
     * Returns entries in the given key range.
     */
    public List<?> getRange(String dbi, List<?> kRange) {
        return ResultSupport.sequence(ClojureRuntime.core("get-range",
                                                         resource(),
                                                         dbi,
                                                         DatalevinForms.rangeInput(kRange)));
    }

    /**
     * Returns entries in the given key range.
     */
    public List<?> getRange(String dbi, RangeSpec kRange) {
        return getRange(dbi, buildRange(kRange));
    }

    /**
     * Returns entries in the given key range with explicit types and paging.
     */
    public List<?> getRange(String dbi,
                            List<?> kRange,
                            String kType,
                            String vType,
                            Integer limit,
                            Integer offset) {
        return getRangeInternal(dbi, kRange, kType, vType, limit, offset);
    }

    /**
     * Returns entries in the given key range with explicit types and paging.
     */
    public List<?> getRange(String dbi,
                            RangeSpec kRange,
                            String kType,
                            String vType,
                            Integer limit,
                            Integer offset) {
        return getRangeInternal(dbi, kRange, kType, vType, limit, offset);
    }

    /**
     * Returns entries in the given key range with explicit types and paging.
     */
    public List<?> getRange(String dbi,
                            List<?> kRange,
                            KVType kType,
                            KVType vType,
                            Integer limit,
                            Integer offset) {
        return getRangeInternal(dbi, kRange, kType, vType, limit, offset);
    }

    /**
     * Returns entries in the given key range with explicit types and paging.
     */
    public List<?> getRange(String dbi,
                            RangeSpec kRange,
                            KVType kType,
                            KVType vType,
                            Integer limit,
                            Integer offset) {
        return getRangeInternal(dbi, kRange, kType, vType, limit, offset);
    }

    /**
     * Visits decoded key-values in the given key range.
     */
    public void visit(String dbi,
                      BiConsumer<Object, Object> visitor,
                      List<?> kRange,
                      String kType,
                      String vType) {
        visitInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits decoded key-values in the given key range.
     */
    public void visit(String dbi,
                      BiConsumer<Object, Object> visitor,
                      RangeSpec kRange,
                      String kType,
                      String vType) {
        visitInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits decoded key-values in the given key range.
     */
    public void visit(String dbi,
                      BiConsumer<Object, Object> visitor,
                      List<?> kRange,
                      KVType kType,
                      KVType vType) {
        visitInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits decoded key-values in the given key range.
     */
    public void visit(String dbi,
                      BiConsumer<Object, Object> visitor,
                      RangeSpec kRange,
                      KVType kType,
                      KVType vType) {
        visitInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits raw key-values in the given key range.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitRaw(String dbi,
                         Consumer<RawKV> visitor,
                         List<?> kRange,
                         String kType,
                         String vType) {
        visitRawInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits raw key-values in the given key range.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitRaw(String dbi,
                         Consumer<RawKV> visitor,
                         RangeSpec kRange,
                         String kType,
                         String vType) {
        visitRawInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits raw key-values in the given key range.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitRaw(String dbi,
                         Consumer<RawKV> visitor,
                         List<?> kRange,
                         KVType kType,
                         KVType vType) {
        visitRawInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Visits raw key-values in the given key range.
     *
     * <p>Decode or copy the supplied raw key/value during the callback.
     */
    public void visitRaw(String dbi,
                         Consumer<RawKV> visitor,
                         RangeSpec kRange,
                         KVType kType,
                         KVType vType) {
        visitRawInternal(dbi, visitor, kRange, kType, vType);
    }

    /**
     * Returns the key-value entry at the given rank with explicit types.
     */
    public Object getEntryByRank(String dbi, long rank, String kType, String vType) {
        return getEntryByRankInternal(dbi, rank, kType, vType);
    }

    /**
     * Returns the key-value entry at the given rank with explicit types.
     */
    public Object getEntryByRank(String dbi, long rank, KVType kType, KVType vType) {
        return getEntryByRankInternal(dbi, rank, kType, vType);
    }

    /**
     * Returns keys in the given range.
     */
    public List<?> keyRange(String dbi, List<?> kRange, String kType, Integer limit, Integer offset) {
        return keyRangeInternal(dbi, kRange, kType, limit, offset);
    }

    /**
     * Returns keys in the given range.
     */
    public List<?> keyRange(String dbi, RangeSpec kRange, String kType, Integer limit, Integer offset) {
        return keyRangeInternal(dbi, kRange, kType, limit, offset);
    }

    /**
     * Returns keys in the given range.
     */
    public List<?> keyRange(String dbi, List<?> kRange, KVType kType, Integer limit, Integer offset) {
        return keyRangeInternal(dbi, kRange, kType, limit, offset);
    }

    /**
     * Returns keys in the given range.
     */
    public List<?> keyRange(String dbi, RangeSpec kRange, KVType kType, Integer limit, Integer offset) {
        return keyRangeInternal(dbi, kRange, kType, limit, offset);
    }

    /**
     * Visits decoded keys in the given range.
     */
    public void visitKeyRange(String dbi,
                              Consumer<Object> visitor,
                              List<?> kRange,
                              String kType) {
        visitKeyRangeInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits decoded keys in the given range.
     */
    public void visitKeyRange(String dbi,
                              Consumer<Object> visitor,
                              RangeSpec kRange,
                              String kType) {
        visitKeyRangeInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits decoded keys in the given range.
     */
    public void visitKeyRange(String dbi,
                              Consumer<Object> visitor,
                              List<?> kRange,
                              KVType kType) {
        visitKeyRangeInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits decoded keys in the given range.
     */
    public void visitKeyRange(String dbi,
                              Consumer<Object> visitor,
                              RangeSpec kRange,
                              KVType kType) {
        visitKeyRangeInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits raw key buffers in the given range.
     *
     * <p>Decode or copy the supplied buffer during the callback.
     */
    public void visitKeyRangeRaw(String dbi,
                                 Consumer<RawBuffer> visitor,
                                 List<?> kRange,
                                 String kType) {
        visitKeyRangeRawInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits raw key buffers in the given range.
     *
     * <p>Decode or copy the supplied buffer during the callback.
     */
    public void visitKeyRangeRaw(String dbi,
                                 Consumer<RawBuffer> visitor,
                                 RangeSpec kRange,
                                 String kType) {
        visitKeyRangeRawInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits raw key buffers in the given range.
     *
     * <p>Decode or copy the supplied buffer during the callback.
     */
    public void visitKeyRangeRaw(String dbi,
                                 Consumer<RawBuffer> visitor,
                                 List<?> kRange,
                                 KVType kType) {
        visitKeyRangeRawInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Visits raw key buffers in the given range.
     *
     * <p>Decode or copy the supplied buffer during the callback.
     */
    public void visitKeyRangeRaw(String dbi,
                                 Consumer<RawBuffer> visitor,
                                 RangeSpec kRange,
                                 KVType kType) {
        visitKeyRangeRawInternal(dbi, visitor, kRange, kType);
    }

    /**
     * Returns the number of keys in the given range.
     */
    public long keyRangeCount(String dbi, List<?> kRange, String kType) {
        return keyRangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the number of keys in the given range.
     */
    public long keyRangeCount(String dbi, RangeSpec kRange, String kType) {
        return keyRangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the number of keys in the given range.
     */
    public long keyRangeCount(String dbi, List<?> kRange, KVType kType) {
        return keyRangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the number of keys in the given range.
     */
    public long keyRangeCount(String dbi, RangeSpec kRange, KVType kType) {
        return keyRangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the approximate number of entries in the given range.
     */
    public long rangeCount(String dbi, List<?> kRange, String kType) {
        return rangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the number of entries in the given range.
     */
    public long rangeCount(String dbi, RangeSpec kRange, String kType) {
        return rangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the approximate number of entries in the given range.
     */
    public long rangeCount(String dbi, List<?> kRange, KVType kType) {
        return rangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Returns the number of entries in the given range.
     */
    public long rangeCount(String dbi, RangeSpec kRange, KVType kType) {
        return rangeCountInternal(dbi, kRange, kType);
    }

    /**
     * Flushes store state to disk.
     */
    public void sync() {
        ClojureRuntime.core("sync", resource());
    }

    /**
     * Flushes store state to disk using the given force flag.
     */
    public void sync(long force) {
        ClojureRuntime.core("sync", resource(), force);
    }

    /**
     * Sets or clears LMDB environment flags for this KV store.
     *
     * <p>Flags may be strings with or without a leading colon, or Clojure
     * keyword values.
     */
    public void setEnvFlags(Collection<?> flags, boolean onOff) {
        ClojureRuntime.core("set-env-flags",
                            resource(),
                            DatalevinForms.envFlagsInput(flags),
                            onOff);
    }

    /**
     * Returns the LMDB environment flags currently in effect.
     */
    @SuppressWarnings("unchecked")
    public Set<?> getEnvFlags() {
        return (Set<?>) ClojureRuntime.core("get-env-flags", resource());
    }

    /**
     * Returns WAL watermarks for this KV store.
     */
    public Map<?, ?> txLogWatermarks() {
        return (Map<?, ?>) ClojureRuntime.core("txlog-watermarks", resource());
    }

    /**
     * Reads committed WAL records from {@code fromLsn}, inclusive.
     */
    public List<?> openTxLog(long fromLsn) {
        return ResultSupport.sequence(ClojureRuntime.core("open-tx-log", resource(), fromLsn));
    }

    /**
     * Reads committed WAL records in the inclusive LSN range.
     */
    public List<?> openTxLog(long fromLsn, long uptoLsn) {
        return ResultSupport.sequence(ClojureRuntime.core("open-tx-log", resource(), fromLsn, uptoLsn));
    }

    /**
     * Creates or rotates the LMDB snapshot for this KV store.
     */
    public Map<?, ?> createSnapshot() {
        return (Map<?, ?>) ClojureRuntime.core("create-snapshot!", resource());
    }

    /**
     * Lists available LMDB snapshots for this KV store.
     */
    public List<?> listSnapshots() {
        return ResultSupport.sequence(ClojureRuntime.core("list-snapshots", resource()));
    }

    /**
     * Runs WAL segment GC for this KV store.
     */
    public Map<?, ?> gcTxLogSegments() {
        return (Map<?, ?>) ClojureRuntime.core("gc-txlog-segments!", resource());
    }

    /**
     * Runs WAL segment GC while retaining records from {@code retainFloorLsn}.
     */
    public Map<?, ?> gcTxLogSegments(long retainFloorLsn) {
        return (Map<?, ?>) ClojureRuntime.core("gc-txlog-segments!", resource(), retainFloorLsn);
    }

    /**
     * Rebuilds this KV store index and returns this handle.
     */
    public KV reIndex() {
        return reIndex((Map<?, ?>) null);
    }

    /**
     * Rebuilds this KV store index with options and returns this handle.
     */
    public KV reIndex(Map<?, ?> opts) {
        Object next = ClojureRuntime.core("re-index",
                                          resource(),
                                          DatalevinForms.optionsInput(opts == null ? Map.of() : opts));
        replaceResource(next);
        return this;
    }

    /**
     * Escape hatch for calling a KV-scoped JSON API operation directly.
     */
    public Object exec(String op, Map<String, ?> args) {
        return execJson(op, args);
    }

    private static List<?> buildRange(RangeSpec range) {
        return range == null ? null : range.build();
    }

    private static Object typeArg(Object type) {
        return DatalevinForms.typeInput(type);
    }

    private static Object rangeArg(Object range) {
        if (range instanceof RangeSpec spec) {
            return DatalevinForms.rangeInput(spec.build());
        }
        return DatalevinForms.rangeInput((List<?>) range);
    }

    private static Object typedRangeArg(Object range, Object type) {
        if (range instanceof RangeSpec spec) {
            return DatalevinForms.rangeInput(spec.build(), type);
        }
        return DatalevinForms.rangeInput((List<?>) range, type);
    }

    private void putListItemsInternal(String listName, Object key, Object values, Object kType, Object vType) {
        ClojureRuntime.core("put-list-items",
                           resource(),
                           listName,
                           ClojureCodec.runtimeInput(key),
                           ClojureCodec.runtimeInput(values),
                           typeArg(kType),
                           typeArg(vType));
    }

    private void delListItemsInternal(String listName, Object key, Object kType) {
        ClojureRuntime.core("del-list-items",
                           resource(),
                           listName,
                           ClojureCodec.runtimeInput(key),
                           typeArg(kType));
    }

    private void delListItemsInternal(String listName, Object key, Object values, Object kType, Object vType) {
        ClojureRuntime.core("del-list-items",
                           resource(),
                           listName,
                           ClojureCodec.runtimeInput(key),
                           ClojureCodec.runtimeInput(values),
                           typeArg(kType),
                           typeArg(vType));
    }

    private List<?> getListInternal(String listName, Object key, Object kType, Object vType) {
        return ResultSupport.sequence(ClojureRuntime.core("get-list",
                                                          resource(),
                                                          listName,
                                                          ClojureCodec.runtimeInput(key),
                                                          typeArg(kType),
                                                          typeArg(vType)));
    }

    private void visitListInternal(String listName,
                                   Consumer<Object> visitor,
                                   Object key,
                                   Object kType,
                                   Object vType) {
        runVisitList(listName,
                     ClojureFns.consumer(visitor),
                     ClojureCodec.runtimeInput(key),
                     typeArg(kType),
                     typeArg(vType));
    }

    private void visitListRawInternal(String listName,
                                      Consumer<RawBuffer> visitor,
                                      Object key,
                                      Object kType) {
        ClojureRuntime.core("visit-list",
                            resource(),
                            listName,
                            ClojureFns.rawBufferConsumer(visitor),
                            ClojureCodec.runtimeInput(key),
                            typeArg(kType),
                            null,
                            true);
    }

    private long listCountInternal(String listName, Object key, Object kType) {
        return ClojureCodec.javaLong(ClojureRuntime.core("list-count",
                                                         resource(),
                                                         listName,
                                                         ClojureCodec.runtimeInput(key),
                                                         typeArg(kType)));
    }

    private boolean inListInternal(String listName, Object key, Object value, Object kType, Object vType) {
        return ClojureCodec.javaBoolean(ClojureRuntime.core("in-list?",
                                                            resource(),
                                                            listName,
                                                            ClojureCodec.runtimeInput(key),
                                                            ClojureCodec.runtimeInput(value),
                                                            typeArg(kType),
                                                            typeArg(vType)));
    }

    private List<?> listRangeInternal(String listName,
                                      Object kRange,
                                      Object kType,
                                      Object vRange,
                                      Object vType,
                                      Integer limit,
                                      Integer offset) {
        if (limit != null && limit <= 0) {
            return List.of();
        }
        Object normalizedKRange = rangeArg(kRange);
        Object normalizedKType = typeArg(kType);
        Object normalizedVRange = rangeArg(vRange);
        Object normalizedVType = typeArg(vType);
        if (useBoundedPage(limit, offset)) {
            ArrayList<Object> results = new ArrayList<>(initialPageCapacity(limit));
            runListRangeFnOp("visit-list-range",
                             listName,
                             ClojureFns.pagedEntries(normalizedOffset(offset),
                                                     normalizedLimit(limit),
                                                     results),
                             normalizedKRange,
                             normalizedKType,
                             normalizedVRange,
                             normalizedVType);
            return results;
        }
        return page(ResultSupport.sequence(runListRangeOp("list-range",
                                                         listName,
                                                         normalizedKRange,
                                                         normalizedKType,
                                                         normalizedVRange,
                                                         normalizedVType)),
                    limit,
                    offset);
    }

    private long listRangeCountInternal(String listName, Object kRange, Object kType) {
        return ClojureCodec.javaLong(ClojureRuntime.core("list-range-count",
                                                         resource(),
                                                         listName,
                                                         rangeArg(kRange),
                                                         typeArg(kType)));
    }

    private List<?> listRangeFilterInternal(String listName,
                                            BiPredicate<Object, Object> predicate,
                                            Object kRange,
                                            Object kType,
                                            Object vRange,
                                            Object vType,
                                            Integer limit,
                                            Integer offset) {
        return runListRangeFilter(listName,
                                  predicate,
                                  rangeArg(kRange),
                                  typeArg(kType),
                                  rangeArg(vRange),
                                  typeArg(vType),
                                  limit,
                                  offset);
    }

    private List<?> listRangeFilterRawInternal(String listName,
                                               Predicate<RawKV> predicate,
                                               Object kRange,
                                               Object kType,
                                               Object vRange,
                                               Object vType,
                                               Integer limit,
                                               Integer offset) {
        return page(ResultSupport.sequence(runListRangeRawFnOp("list-range-filter",
                                                               listName,
                                                               ClojureFns.rawKvPredicate(predicate),
                                                               rangeArg(kRange),
                                                               typeArg(kType),
                                                               rangeArg(vRange),
                                                               typeArg(vType))),
                    limit,
                    offset);
    }

    private List<?> listRangeKeepInternal(String listName,
                                          BiFunction<Object, Object, ?> fn,
                                          Object kRange,
                                          Object kType,
                                          Object vRange,
                                          Object vType,
                                          Integer limit,
                                          Integer offset) {
        return runListRangeKeep(listName,
                                fn,
                                rangeArg(kRange),
                                typeArg(kType),
                                rangeArg(vRange),
                                typeArg(vType),
                                limit,
                                offset);
    }

    private List<?> listRangeKeepRawInternal(String listName,
                                             Function<RawKV, ?> fn,
                                             Object kRange,
                                             Object kType,
                                             Object vRange,
                                             Object vType,
                                             Integer limit,
                                             Integer offset) {
        return page(ResultSupport.sequence(runListRangeRawFnOp("list-range-keep",
                                                               listName,
                                                               ClojureFns.rawKvFunction(fn),
                                                               rangeArg(kRange),
                                                               typeArg(kType),
                                                               rangeArg(vRange),
                                                               typeArg(vType))),
                    limit,
                    offset);
    }

    private Object listRangeSomeInternal(String listName,
                                         BiFunction<Object, Object, ?> fn,
                                         Object kRange,
                                         Object kType,
                                         Object vRange,
                                         Object vType) {
        return runListRangeFnOp("list-range-some",
                                listName,
                                ClojureFns.biFunction(fn),
                                rangeArg(kRange),
                                typeArg(kType),
                                rangeArg(vRange),
                                typeArg(vType));
    }

    private Object listRangeSomeRawInternal(String listName,
                                            Function<RawKV, ?> fn,
                                            Object kRange,
                                            Object kType,
                                            Object vRange,
                                            Object vType) {
        return runListRangeRawFnOp("list-range-some",
                                   listName,
                                   ClojureFns.rawKvFunction(fn),
                                   rangeArg(kRange),
                                   typeArg(kType),
                                   rangeArg(vRange),
                                   typeArg(vType));
    }

    private long listRangeFilterCountInternal(String listName,
                                              BiPredicate<Object, Object> predicate,
                                              Object kRange,
                                              Object kType,
                                              Object vRange,
                                              Object vType) {
        return ClojureCodec.javaLong(runListRangeFnOp("list-range-filter-count",
                                                      listName,
                                                      ClojureFns.biPredicate(predicate),
                                                      rangeArg(kRange),
                                                      typeArg(kType),
                                                      rangeArg(vRange),
                                                      typeArg(vType)));
    }

    private long listRangeFilterCountRawInternal(String listName,
                                                 Predicate<RawKV> predicate,
                                                 Object kRange,
                                                 Object kType,
                                                 Object vRange,
                                                 Object vType) {
        return ClojureCodec.javaLong(runListRangeRawFnOp("list-range-filter-count",
                                                         listName,
                                                         ClojureFns.rawKvPredicate(predicate),
                                                         rangeArg(kRange),
                                                         typeArg(kType),
                                                         rangeArg(vRange),
                                                         typeArg(vType)));
    }

    private void visitListRangeInternal(String listName,
                                        BiConsumer<Object, Object> visitor,
                                        Object kRange,
                                        Object kType,
                                        Object vRange,
                                        Object vType) {
        runListRangeFnOp("visit-list-range",
                         listName,
                         ClojureFns.biConsumer(visitor),
                         rangeArg(kRange),
                         typeArg(kType),
                         rangeArg(vRange),
                         typeArg(vType));
    }

    private void visitListRangeRawInternal(String listName,
                                           Consumer<RawKV> visitor,
                                           Object kRange,
                                           Object kType,
                                           Object vRange,
                                           Object vType) {
        runListRangeRawFnOp("visit-list-range",
                            listName,
                            ClojureFns.rawKvConsumer(visitor),
                            rangeArg(kRange),
                            typeArg(kType),
                            rangeArg(vRange),
                            typeArg(vType));
    }

    private void visitInternal(String dbi,
                               BiConsumer<Object, Object> visitor,
                               Object kRange,
                               Object kType,
                               Object vType) {
        runVisitRange(dbi,
                      ClojureFns.biConsumer(visitor),
                      rangeArg(kRange),
                      typeArg(kType),
                      typeArg(vType));
    }

    private void visitRawInternal(String dbi,
                                  Consumer<RawKV> visitor,
                                  Object kRange,
                                  Object kType,
                                  Object vType) {
        ClojureRuntime.core("visit",
                            resource(),
                            dbi,
                            ClojureFns.rawKvConsumer(visitor),
                            rangeArg(kRange),
                            typeArg(kType),
                            typeArg(vType),
                            true);
    }

    private void visitKeyRangeInternal(String dbi,
                                       Consumer<Object> visitor,
                                       Object kRange,
                                       Object kType) {
        runVisitKeyRange(dbi,
                         ClojureFns.consumer(visitor),
                         rangeArg(kRange),
                         typeArg(kType));
    }

    private void visitKeyRangeRawInternal(String dbi,
                                          Consumer<RawBuffer> visitor,
                                          Object kRange,
                                          Object kType) {
        ClojureRuntime.core("visit-key-range",
                            resource(),
                            dbi,
                            ClojureFns.rawBufferConsumer(visitor),
                            rangeArg(kRange),
                            typeArg(kType),
                            true);
    }

    private Object listRangeFirstInternal(String listName,
                                          Object kRange,
                                          Object kType,
                                          Object vRange,
                                          Object vType) {
        return runListRangeOp("list-range-first",
                              listName,
                              rangeArg(kRange),
                              typeArg(kType),
                              rangeArg(vRange),
                              typeArg(vType));
    }

    private List<?> listRangeFirstNInternal(String listName,
                                            long n,
                                            Object kRange,
                                            Object kType,
                                            Object vRange,
                                            Object vType) {
        return ResultSupport.sequence(runListRangeFirstN(listName,
                                                         n,
                                                         rangeArg(kRange),
                                                         typeArg(kType),
                                                         rangeArg(vRange),
                                                         typeArg(vType)));
    }

    private long keyRangeListCountInternal(String listName, Object kRange, Object kType) {
        return ClojureCodec.javaLong(ClojureRuntime.core("key-range-list-count",
                                                         resource(),
                                                         listName,
                                                         rangeArg(kRange),
                                                         typeArg(kType)));
    }

    private Object transactInternal(String dbiName, Object txs, Object kType, Object vType) {
        Object normalizedKType = typeArg(kType);
        Object normalizedVType = typeArg(vType);
        if (normalizedKType == null && normalizedVType == null) {
            return ClojureRuntime.core("transact-kv",
                                      resource(),
                                      dbiName,
                                      DatalevinForms.kvTxsInput(txs));
        }
        if (normalizedVType == null) {
            return ClojureRuntime.core("transact-kv",
                                      resource(),
                                      dbiName,
                                      DatalevinForms.kvTxsInput(txs, normalizedKType, null),
                                      normalizedKType);
        }
        return ClojureRuntime.core("transact-kv",
                                  resource(),
                                  dbiName,
                                  DatalevinForms.kvTxsInput(txs, normalizedKType, normalizedVType),
                                  normalizedKType,
                                  normalizedVType);
    }

    private Object getValueInternal(String dbi, Object key, Object kType, Object vType, boolean ignoreKey) {
        Object normalizedKType = typeArg(kType);
        Object normalizedVType = typeArg(vType);
        return ClojureRuntime.core("get-value",
                                  resource(),
                                  dbi,
                                  DatalevinForms.kvInput(key, normalizedKType),
                                  normalizedKType,
                                  normalizedVType,
                                  ignoreKey);
    }

    private Long getRankInternal(String dbi, Object key, Object kType) {
        return ClojureCodec.javaNullableLong(ClojureRuntime.core("get-rank",
                                                                 resource(),
                                                                 dbi,
                                                                 ClojureCodec.runtimeInput(key),
                                                                 typeArg(kType)));
    }

    private Object getByRankInternal(String dbi, long rank, Object kType, Object vType, boolean ignoreKey) {
        return ClojureRuntime.core("get-by-rank",
                                  resource(),
                                  dbi,
                                  rank,
                                  typeArg(kType),
                                  typeArg(vType),
                                  ignoreKey);
    }

    private List<?> getRangeInternal(String dbi,
                                     Object kRange,
                                     Object kType,
                                     Object vType,
                                     Integer limit,
                                     Integer offset) {
        if (limit != null && limit <= 0) {
            return List.of();
        }
        Object normalizedKType = typeArg(kType);
        Object normalizedVType = typeArg(vType);
        Object normalizedKRange = typedRangeArg(kRange, normalizedKType);
        if (useBoundedPage(limit, offset)) {
            ArrayList<Object> results = new ArrayList<>(initialPageCapacity(limit));
            runVisitRange(dbi,
                          ClojureFns.pagedEntries(normalizedOffset(offset),
                                                  normalizedLimit(limit),
                                                  results),
                          normalizedKRange,
                          normalizedKType,
                          normalizedVType);
            return results;
        }
        return page(ResultSupport.sequence(runGetRange(dbi,
                                                       normalizedKRange,
                                                       normalizedKType,
                                                       normalizedVType)),
                    limit,
                    offset);
    }

    private Object getEntryByRankInternal(String dbi, long rank, Object kType, Object vType) {
        return getByRankInternal(dbi, rank, kType, vType, false);
    }

    private List<?> keyRangeInternal(String dbi, Object kRange, Object kType, Integer limit, Integer offset) {
        if (limit != null && limit <= 0) {
            return List.of();
        }
        Object normalizedKRange = rangeArg(kRange);
        Object normalizedKType = typeArg(kType);
        if (useBoundedPage(limit, offset)) {
            ArrayList<Object> results = new ArrayList<>(initialPageCapacity(limit));
            runVisitKeyRange(dbi,
                             ClojureFns.pagedValues(normalizedOffset(offset),
                                                    normalizedLimit(limit),
                                                    results),
                             normalizedKRange,
                             normalizedKType);
            return results;
        }
        return page(ResultSupport.sequence(runKeyRange(dbi,
                                                       normalizedKRange,
                                                       normalizedKType)),
                    limit,
                    offset);
    }

    private long keyRangeCountInternal(String dbi, Object kRange, Object kType) {
        Object normalizedKType = typeArg(kType);
        if (normalizedKType == null) {
            return ClojureCodec.javaLong(ClojureRuntime.core("key-range-count",
                                                             resource(),
                                                             dbi,
                                                             rangeArg(kRange)));
        }
        return ClojureCodec.javaLong(ClojureRuntime.core("key-range-count",
                                                         resource(),
                                                         dbi,
                                                         rangeArg(kRange),
                                                         normalizedKType));
    }

    private long rangeCountInternal(String dbi, Object kRange, Object kType) {
        Object normalizedKType = typeArg(kType);
        if (normalizedKType == null) {
            return ClojureCodec.javaLong(ClojureRuntime.core("range-count",
                                                             resource(),
                                                             dbi,
                                                             rangeArg(kRange)));
        }
        return ClojureCodec.javaLong(ClojureRuntime.core("range-count",
                                                         resource(),
                                                         dbi,
                                                         rangeArg(kRange),
                                                         normalizedKType));
    }

    private List<?> page(List<?> items, Integer limit, Integer offset) {
        int start = offset == null ? 0 : Math.max(offset, 0);
        if (start >= items.size()) {
            return List.of();
        }
        int end = limit == null ? items.size() : Math.min(items.size(), start + Math.max(limit, 0));
        if (end <= start) {
            return List.of();
        }
        if (start == 0 && end == items.size()) {
            return items;
        }
        return new PagedListView(items, start, end - start);
    }

    private void runVisitList(String listName, Object visitor, Object key, Object kType, Object vType) {
        ClojureRuntime.core("visit-list", resource(), listName, visitor, key, kType, vType, false);
    }

    private void runVisitRange(String dbi,
                               Object visitor,
                               Object kRange,
                               Object kType,
                               Object vType) {
        ClojureRuntime.core("visit", resource(), dbi, visitor, kRange, kType, vType, false);
    }

    private void runVisitKeyRange(String dbi,
                                  Object visitor,
                                  Object kRange,
                                  Object kType) {
        ClojureRuntime.core("visit-key-range", resource(), dbi, visitor, kRange, kType, false);
    }

    private Object runListRangeOp(String op,
                                  String listName,
                                  Object kRange,
                                  Object kType,
                                  Object vRange,
                                  Object vType) {
        return ClojureRuntime.core(op, resource(), listName, kRange, kType, vRange, vType);
    }

    private Object runListRangeFnOp(String op,
                                    String listName,
                                    Object fn,
                                    Object kRange,
                                    Object kType,
                                    Object vRange,
                                    Object vType) {
        return ClojureRuntime.core(op, resource(), listName, fn, kRange, kType, vRange, vType, false);
    }

    private Object runListRangeRawFnOp(String op,
                                       String listName,
                                       Object fn,
                                       Object kRange,
                                       Object kType,
                                       Object vRange,
                                       Object vType) {
        return ClojureRuntime.core(op, resource(), listName, fn, kRange, kType, vRange, vType, true);
    }

    private List<?> runListRangeFilter(String listName,
                                       BiPredicate<Object, Object> predicate,
                                       Object kRange,
                                       Object kType,
                                       Object vRange,
                                       Object vType,
                                       Integer limit,
                                       Integer offset) {
        if (limit != null && limit <= 0) {
            return List.of();
        }
        if (!useBoundedPage(limit, offset)) {
            return page(ResultSupport.sequence(runListRangeFnOp("list-range-filter",
                                                                listName,
                                                                ClojureFns.biPredicate(predicate),
                                                                kRange,
                                                                kType,
                                                                vRange,
                                                                vType)),
                        limit,
                        offset);
        }
        ArrayList<Object> results = new ArrayList<>(initialPageCapacity(limit));
        runListRangeFnOp("visit-list-range",
                         listName,
                         ClojureFns.pagedFilter(predicate,
                                                normalizedOffset(offset),
                                                normalizedLimit(limit),
                                                results),
                         kRange,
                         kType,
                         vRange,
                         vType);
        return results;
    }

    private List<?> runListRangeKeep(String listName,
                                     BiFunction<Object, Object, ?> fn,
                                     Object kRange,
                                     Object kType,
                                     Object vRange,
                                     Object vType,
                                     Integer limit,
                                     Integer offset) {
        if (limit != null && limit <= 0) {
            return List.of();
        }
        if (!useBoundedPage(limit, offset)) {
            return page(ResultSupport.sequence(runListRangeFnOp("list-range-keep",
                                                                listName,
                                                                ClojureFns.biFunction(fn),
                                                                kRange,
                                                                kType,
                                                                vRange,
                                                                vType)),
                        limit,
                        offset);
        }
        ArrayList<Object> results = new ArrayList<>(initialPageCapacity(limit));
        runListRangeFnOp("visit-list-range",
                         listName,
                         ClojureFns.pagedKeep(fn,
                                              normalizedOffset(offset),
                                              normalizedLimit(limit),
                                              results),
                         kRange,
                         kType,
                         vRange,
                         vType);
        return results;
    }

    private static boolean useBoundedPage(Integer limit, Integer offset) {
        return (limit != null && limit > 0) || normalizedOffset(offset) > 0;
    }

    private static int normalizedOffset(Integer offset) {
        return offset == null ? 0 : Math.max(offset, 0);
    }

    private static int normalizedLimit(Integer limit) {
        return limit == null ? Integer.MAX_VALUE : Math.max(limit, 0);
    }

    private static int initialPageCapacity(Integer limit) {
        return limit == null ? 16 : Math.max(limit, 0);
    }

    private Object runListRangeFirstN(String listName,
                                      long n,
                                      Object kRange,
                                      Object kType,
                                      Object vRange,
                                      Object vType) {
        return ClojureRuntime.core("list-range-first-n", resource(), listName, n, kRange, kType, vRange, vType);
    }

    private Object runGetRange(String dbi, Object kRange, Object kType, Object vType) {
        if (kType == null) {
            return ClojureRuntime.core("get-range", resource(), dbi, kRange);
        }
        if (vType == null) {
            return ClojureRuntime.core("get-range", resource(), dbi, kRange, kType);
        }
        return ClojureRuntime.core("get-range", resource(), dbi, kRange, kType, vType);
    }

    private Object runKeyRange(String dbi, Object kRange, Object kType) {
        if (kType == null) {
            return ClojureRuntime.core("key-range", resource(), dbi, kRange);
        }
        return ClojureRuntime.core("key-range", resource(), dbi, kRange, kType);
    }

    private static final class PagedListView extends java.util.AbstractList<Object> {

        private final List<?> items;
        private final int start;
        private final int size;

        private PagedListView(List<?> items, int start, int size) {
            this.items = items;
            this.start = start;
            this.size = size;
        }

        @Override
        public Object get(int index) {
            if (index < 0 || index >= size) {
                throw new IndexOutOfBoundsException(index);
            }
            return items.get(start + index);
        }

        @Override
        public int size() {
            return size;
        }
    }
}
