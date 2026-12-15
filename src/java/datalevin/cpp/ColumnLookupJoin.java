/*
 * Copyright (c) Huahai Yang. All rights reserved.
 * The use and distribution terms for this software are covered by the
 * Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
 * which can be found in the file LICENSE at the root of this distribution.
 * By using this software in any fashion, you are agreeing to be bound by
 * the terms of this license.
 * You must not remove this notice.
 */
package datalevin.cpp;

import clojure.lang.IFn;
import datalevin.cpp.ColumnInput.Batch;
import datalevin.cpp.ColumnInput.Block;
import java.util.ArrayList;
import java.util.List;
import org.eclipse.collections.impl.map.mutable.primitive.LongLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap;

/** Probe a unique long-key build relation with a borrowed fact projection. */
public final class ColumnLookupJoin {
    private final LongObjectHashMap<Object[]> index;
    private final int value;
    private long matches;

    private ColumnLookupJoin(int n, int value) {
        index = new LongObjectHashMap<>(n);
        this.value = value;
    }

    /** A duplicate key invalidates the one-output-per-fact proof. */
    public static ColumnLookupJoin build(List<Object[]> rows, int key,
                                         int value, int limit, IFn check) {
        if (rows.size() > limit) return null;
        var join = new ColumnLookupJoin(rows.size(), value);
        for (int i = 0; i < rows.size(); i++) {
            if (i % ColumnInput.ROWS == 0) check.invoke();
            Object[] row = rows.get(i);
            if (!(row[key] instanceof Long id) ||
                !(row[value] instanceof Long) ||
                join.index.put(id.longValue(), row) != null) return null;
        }
        return join;
    }

    public long matches() { return matches; }

    /** Keep one accumulator across every block and partition. */
    public List<Object[]> count(ColumnInput[] parts, int[] slots, int key,
                                ColumnFilter[] tests, IFn check) {
        var totals = new LongLongHashMap();
        probe(parts, slots, key, tests, totals, null, check);
        var rows = new ArrayList<Object[]>(totals.size());
        totals.forEachKeyValue((k, v) -> {
            if (rows.size() % ColumnInput.ROWS == 0) check.invoke();
            rows.add(new Object[]{k, v});
        });
        return rows;
    }

    /** Stream batches into the next operator. False discards private work. */
    public boolean batches(ColumnInput[] parts, int[] slots, int key,
                           ColumnFilter[] tests,
                           java.util.function.Predicate<Batch> sink,
                           IFn check) {
        return probe(parts, slots, key, tests, null, sink, check);
    }

    private boolean probe(ColumnInput[] parts, int[] slots, int key,
                          ColumnFilter[] tests, LongLongHashMap totals,
                          java.util.function.Predicate<Batch> sink,
                          IFn check) {
        int[] offsets = sink == null ? null : new int[ColumnInput.ROWS];
        for (ColumnInput part : parts) {
            check.invoke();
            var select = tests.length == 0 ? null
                : new ColumnFilter.Selection(part, slots, tests);
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                Block block = part.block(b);
                int n = select == null ? block.size : select.select(block);
                long[] payload = null;
                int hits = 0;
                for (int j = 0; j < n; j++) {
                    int i = select == null ? j : select.rows[j];
                    Object[] row = index.get(block.longValue(key, i));
                    if (row == null) continue;
                    long v = (long) row[value];
                    if (totals != null) totals.addToValue(v, 1);
                    else {
                        if (payload == null) payload = new long[block.size];
                        payload[i] = v;
                        offsets[hits] = i;
                    }
                    hits++;
                }
                matches += hits;
                if (payload != null && !sink.test(new Batch(
                        block.appendLong(payload), offsets, hits)))
                    return false;
            }
        }
        check.invoke();
        return true;
    }
}
