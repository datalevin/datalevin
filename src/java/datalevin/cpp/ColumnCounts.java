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
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import org.eclipse.collections.impl.map.mutable.primitive.LongLongHashMap;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;

/** Count rows or distinct values in a partition of a sealed projection. */
public final class ColumnCounts {
    private final ColumnInput input;
    private final int first, second, value, stride;
    private final long[] counts;
    private final LongLongHashMap frequencies;
    private final BitSet[] codes;
    private final LongHashSet[] keys;
    private long matched;

    private ColumnCounts(ColumnInput input, int first, int second, int value,
                         int stride, int groups) {
        this.input = input;
        this.first = first;
        this.second = second;
        this.value = value;
        this.stride = stride;
        frequencies = first >= 0 && input.kind(first) == ColumnInput.LONG
            ? new LongLongHashMap() : null;
        counts = new long[groups];
        codes = value >= 0 && input.kind(value) > 0 ? new BitSet[groups] : null;
        keys = value >= 0 && codes == null ? new LongHashSet[groups] : null;
    }

    /**
     * Negative positions denote absent groups or a row count. The planner
     * admits one long frequency key or up to two dictionary group keys.
     * A null result discards the reduction if its workspace limit is hit.
     */
    public static ColumnCounts scan(ColumnInput input, int[] slots,
                                    int first, int second, int value,
                                    int limit, ColumnFilter[] filters,
                                    IFn check) {
        int stride = second < 0 ? 1 : input.kind(second);
        int width = first < 0 ? 1 : Math.max(0, input.kind(first));
        long groups = (long) width * stride;
        if (groups > Math.min(65536, limit)) return null;
        if (value >= 0 && groups * input.kind(value) > limit) return null;
        var state = new ColumnCounts(input, first, second, value,
                                     stride, (int) groups);
        boolean countOnly = first < 0 && value < 0;
        var selection = filters.length == 0 ? null
            : new ColumnFilter.Selection(input, slots, filters, countOnly);
        return state.read(selection, limit, check) ? state : null;
    }

    private boolean read(ColumnFilter.Selection selection, int limit,
                         IFn check) {
        int distinct = 0;
        for (int b = 0; b < input.blockCount(); b++) {
            check.invoke();
            var block = input.block(b);
            int n = selection == null ? block.size : selection.select(block);
            matched += n;
            if (first < 0 && value < 0) {
                counts[0] += n;
                continue;
            }
            for (int j = 0; j < n; j++) {
                int i = selection == null ? j : selection.rows[j];
                if (frequencies != null) {
                    frequencies.addToValue(block.longValue(first, i), 1);
                    continue;
                }
                int g = first < 0 ? 0 : block.code(first, i);
                if (second >= 0) g = g * stride + block.code(second, i);
                counts[g]++;
                if (codes != null) {
                    if (codes[g] == null) codes[g] = new BitSet();
                    codes[g].set(block.code(value, i));
                } else if (keys != null) {
                    if (keys[g] == null) keys[g] = new LongHashSet();
                    if (keys[g].add(block.longValue(value, i))) distinct++;
                }
            }
            if (distinct > limit ||
                    (frequencies != null && frequencies.size() > limit))
                return false;
        }
        return true;
    }

    /** A scalar count needs neither offsets nor a per-row group update. */
    public static ColumnCounts count(ColumnInput part,
            ColumnKernels.Reduction kernel, IFn check) {
        var state = new ColumnCounts(part, -1, -1, -1, 1, 1);
        state.matched = state.counts[0] = kernel.scan(part, null, check);
        return state;
    }

    public long matched() { return matched; }

    private static final class Total {
        long rows;
        HashSet<String> values;
        LongHashSet longs;

        long result() {
            if (values != null) return values.size();
            if (longs != null) return longs.size();
            return rows;
        }
    }

    private List<Object> group(int g) {
        if (first < 0) return List.of();
        String a = input.dictionaryValue(first, g / stride);
        if (second < 0) return List.of(a);
        return List.of(a, input.dictionaryValue(second, g % stride));
    }

    private void merge(Total total, int g, IFn check) {
        total.rows += counts[g];
        if (codes != null) {
            if (total.values == null) total.values = new HashSet<>();
            var set = codes[g];
            for (int c = set.nextSetBit(0); c >= 0; c = set.nextSetBit(c + 1))
                total.values.add(input.dictionaryValue(value, c));
        } else if (keys != null) {
            if (total.longs == null) {
                total.longs = keys[g];
            } else {
                var it = keys[g].longIterator();
                for (int i = 0; it.hasNext(); i++) {
                    if (i % ColumnInput.ROWS == 0) check.invoke();
                    total.longs.add(it.next());
                }
            }
        }
    }

    /** Merge once. Partition-local dictionary codes need value equality. */
    public static List<List<Object>> finish(List<ColumnCounts> parts,
                                            IFn check) {
        var rows = new ArrayList<List<Object>>();
        var frequencies = parts.get(0).frequencies;
        if (frequencies != null) {
            for (int p = 1; p < parts.size(); p++) {
                int[] seen = {0};
                parts.get(p).frequencies.forEachKeyValue((k, v) -> {
                    if (seen[0]++ % ColumnInput.ROWS == 0) check.invoke();
                    frequencies.addToValue(k, v);
                });
            }
            frequencies.forEachKeyValue((k, v) -> {
                if (rows.size() % ColumnInput.ROWS == 0) check.invoke();
                rows.add(List.of(k, v));
            });
            return rows;
        }
        var totals = new HashMap<List<Object>, Total>();
        for (var part : parts) {
            for (int g = 0; g < part.counts.length; g++) {
                if (g % 256 == 0) check.invoke();
                if (part.counts[g] == 0) continue;
                var total = totals.computeIfAbsent(part.group(g),
                    x -> new Total());
                part.merge(total, g, check);
            }
        }
        totals.forEach((k, v) -> {
            if (rows.size() % ColumnInput.ROWS == 0) check.invoke();
            var row = new ArrayList<>(k);
            row.add(v.result());
            rows.add(row);
        });
        return rows;
    }
}
