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
import datalevin.utl.GroupedAggregate;
import java.util.List;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;

/** Hash join with a bounded, synchronous stream of matching position pairs. */
public final class ColumnExpansion {
    private final LongIntHashMap heads;
    private final int[] next;
    private final ColumnBuild build;

    ColumnExpansion(ColumnBuild build, int size, int capacity) {
        heads = new LongIntHashMap(size);
        next = new int[capacity];
        this.build = build;
    }

    void insert(long key, int position) {
        next[position] = heads.get(key);
        heads.put(key, position + 1);
    }

    /** Tuple fallback for payload attributes too large to scan in full. */
    public static ColumnExpansion build(List<Object[]> rows, int[] types,
                                        int limit, IFn check) {
        int n = rows.size();
        if (n > limit || types.length == 0 || types[0] != ColumnInput.LONG)
            return null;
        int[] layout = new int[types.length + 1];
        layout[0] = ColumnInput.LONG;
        System.arraycopy(types, 0, layout, 1, types.length);
        var writer = new ColumnBuild.Writer(layout, n);
        for (int i = 0; i < n; i++) {
            if (i % ColumnInput.ROWS == 0) check.invoke();
            if (!writer.putTuple(i, rows.get(i))) return null;
        }
        return writer.finish().expand(check);
    }

    /** Borrow each input block until its last match has been consumed.
     * A single key can fill many batches, so check inside the fanout. */
    public void scan(ColumnAggregate.Loop loop, ColumnInput[] parts,
            int[] slots, int key, ColumnFilter[] tests, int[] keys,
            int[] keySlots, GroupedAggregate output, int capacity, IFn check) {
        if (capacity <= 0 || capacity > ColumnInput.ROWS)
            throw new IllegalArgumentException("Invalid batch capacity");
        int[] rows = new int[capacity];
        int[] hits = new int[capacity];
        for (ColumnInput part : parts) {
            var state = ColumnAggregate.partition(part, keys, keySlots,
                                                  output, null);
            var filter = new ColumnFilter.Selection(part, slots, tests);
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                Block block = part.block(b);
                int size = filter.select(block);
                int n = 0;
                for (int j = 0; j < size; j++) {
                    int row = filter.rows[j];
                    int p = heads.get(block.longValue(key, row));
                    while (p != 0) {
                        rows[n] = row;
                        hits[n++] = p - 1;
                        p = next[p - 1];
                        if (n == capacity) {
                            check.invoke();
                            loop.reduce(new Batch(block, rows, n, build, hits),
                                        state);
                            n = 0;
                        }
                    }
                }
                if (n > 0)
                    loop.reduce(new Batch(block, rows, n, build, hits), state);
            }
        }
        check.invoke();
    }
}
