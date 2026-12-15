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
import datalevin.cpp.ColumnInput.Block;
import java.util.List;

/** A worst-first heap of primitive sort keys and borrowed row locations. */
public final class ColumnTopKHeap {
    private final long[] keys, ties;
    private final Block[] blocks;
    private final int[] positions;
    private int size;
    private long matches;

    public long matches() { return matches; }

    public ColumnTopKHeap(int capacity) {
        keys = new long[capacity];
        ties = new long[capacity];
        blocks = new Block[capacity];
        positions = new int[capacity];
    }

    private static Object[] project(Block block, int i, int[] output) {
        Object[] row = new Object[output.length];
        for (int c = 0; c < row.length; c++)
            row[c] = block.value(output[c], i);
        return row;
    }

    private boolean worse(int i, long key, long tie) {
        return keys[i] > key || (keys[i] == key && ties[i] > tie);
    }

    private void swap(int i, int j) {
        long k = keys[i]; keys[i] = keys[j]; keys[j] = k;
        long t = ties[i]; ties[i] = ties[j]; ties[j] = t;
        Block b = blocks[i]; blocks[i] = blocks[j]; blocks[j] = b;
        int p = positions[i]; positions[i] = positions[j]; positions[j] = p;
    }

    private void sink() {
        int parent = 0;
        for (int child = 1; child < size; child = 2 * parent + 1) {
            if (child + 1 < size && worse(child + 1, keys[child], ties[child]))
                child++;
            if (!worse(child, keys[parent], ties[parent])) return;
            swap(parent, child);
            parent = child;
        }
    }

    private void offer(long key, long tie, Block block, int i) {
        boolean full = size == keys.length;
        if (full && !worse(0, key, tie)) return;
        int p = full ? 0 : size++;
        keys[p] = key;
        ties[p] = tie;
        blocks[p] = block;
        positions[p] = i;
        if (full) sink();
        else while (p > 0) {
            int parent = (p - 1) >>> 1;
            if (!worse(p, keys[parent], ties[parent])) break;
            swap(p, parent);
            p = parent;
        }
    }

    /**
     * Add a contiguous block range to a worker's heap. A NaN primary
     * cannot be totally ordered by Clojure compare, so decline the plan.
     */
    public boolean scan(ColumnInput part, int from, int to, int[] slots,
                        int primary, int tie, boolean desc, boolean reverse,
                        ColumnFilter[] filters, IFn check) {
        boolean floating = part.kind(primary) == ColumnInput.DOUBLE;
        var select = filters.length == 0 ? null
            : new ColumnFilter.Selection(part, slots, filters);
        for (int b = from; b < to; b++) {
            check.invoke();
            Block block = part.block(b);
            int n = select == null ? block.size : select.select(block);
            if (!scan(block, select == null ? null : select.rows, n,
                      primary, tie, floating, desc, reverse)) return false;
        }
        return true;
    }

    /** Rank selected rows directly, keeping only winning block locations. */
    public boolean scan(ColumnInput.Batch batch, int primary, int tie,
                        boolean floating, boolean desc, boolean reverse) {
        return scan(batch.block(), batch.rows(), batch.size(), primary, tie,
                    floating, desc, reverse);
    }

    private boolean scan(Block block, int[] rows, int n, int primary, int tie,
                         boolean floating, boolean desc, boolean reverse) {
        matches += n;
        for (int j = 0; j < n; j++) {
            int i = rows == null ? j : rows[j];
            long key;
            if (floating) {
                double x = block.doubleValue(primary, i);
                if (Double.isNaN(x)) return false;
                // Signed zeros compare equal. Flip the magnitude bits
                // of negatives to order doubles as signed longs.
                long bits = Double.doubleToRawLongBits(x == 0 ? 0 : x);
                key = bits ^ ((bits >> 63) & Long.MAX_VALUE);
            } else key = block.longValue(primary, i);
            long t = block.longValue(tie, i);
            // Complement to reverse order even at Long.MIN_VALUE.
            offer(desc ? ~key : key, reverse ? ~t : t, block, i);
        }
        return true;
    }

    /** Merge worker heaps and decode only the page after the offset. */
    public static Object[][] finish(List<ColumnTopKHeap> parts, int[] output,
                                    int skip, IFn check) {
        var first = parts.get(0);
        var all = first;
        if (parts.size() > 1) {
            all = new ColumnTopKHeap(first.keys.length);
            for (var local : parts) {
                for (int i = 0; i < local.size; i++) {
                    if (i % 1024 == 0) check.invoke();
                    all.offer(local.keys[i], local.ties[i], local.blocks[i],
                              local.positions[i]);
                }
            }
        }
        Object[][] rows = new Object[Math.max(0, all.size - skip)][];
        for (int i = rows.length - 1; i >= 0; i--) {
            if (i % 1024 == 0) check.invoke();
            rows[i] = project(all.blocks[0], all.positions[0], output);
            all.swap(0, --all.size);
            all.sink();
        }
        return rows;
    }
}
