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
import datalevin.utl.GroupedAggregate.Group;

/** Partition-local output for a generated loop over selected columns. */
public final class ColumnAggregate {
    public interface Loop {
        void reduce(Batch batch, ColumnAggregate output);
    }

    /** Sum selected rows in input order, continuing across block boundaries. */
    public static Loop sum(int slot, int factor) {
        return (batch, out) -> {
            Block block = batch.block();
            int[] rows = batch.rows();
            int n = batch.size();
            if (n == 0) return;
            if (out.groups[0] == null) out.start(block, rows[0], 0);
            double[] x = (double[]) block.vector(slot);
            double total = out.totals[1];
            if (factor < 0) {
                for (int i = 0; i < n; i++) total += x[rows[i]];
            } else {
                double[] y = (double[]) block.vector(factor);
                for (int i = 0; i < n; i++) {
                    int j = rows[i];
                    total += x[j] * y[j];
                }
            }
            out.totals[0] += n;
            out.totals[1] = total;
        };
    }

    private final GroupedAggregate output;
    private final ColumnLookupJoin lookup;
    private final Group[] groups;
    private final Object[] keys;
    private double[] totals;
    private final int first, second, stride, a, b;

    private ColumnAggregate(GroupedAggregate output, int[] keyColumns,
                            int[] keySlots, int size, int stride,
                            ColumnLookupJoin lookup) {
        this.output = output;
        this.lookup = lookup;
        this.stride = stride;
        groups = new Group[size];
        a = keyColumns.length > 0 ? keyColumns[0] : -1;
        b = keyColumns.length > 1 ? keyColumns[1] : -1;
        first = a < 0 || keySlots == null ? -1 : keySlots[0];
        second = b < 0 ? -1 : keySlots[1];
        keys = new Object[Math.max(a, b) + 1];
    }

    public Long probe(long key) { return lookup.lookup(key); }

    /** A numeric key may come from either input. */
    public Group beginKey(Long payload) {
        keys[a] = payload;
        return output.beginRow(keys);
    }

    /** Decode group keys only on first use. Codes are local to this input. */
    public Group begin(Block block, int row) {
        int id = index(block, row);
        Group group = groups[id];
        if (group == null) return start(block, row, id);
        group.countRow();
        return group;
    }

    private int index(Block block, int row) {
        int id = first < 0 ? 0 : block.code(first, row);
        if (second >= 0) id = id * stride + block.code(second, row);
        return id;
    }

    private Group start(Block block, int row, int id) {
        if (first >= 0) keys[a] = block.value(first, row);
        if (second >= 0) keys[b] = block.value(second, row);
        return groups[id] = output.beginRow(keys);
    }

    /** One count followed by one sum per distinct double slot. */
    public double[] totals() { return totals; }

    /** Register groups in input order and count each qualifying row. */
    public int offset(Block block, int row, int width) {
        int id = index(block, row);
        if (groups[id] == null) start(block, row, id);
        int base = id * width;
        totals[base]++;
        return base;
    }

    /** Limit per-partition accumulator scratch to 32 KiB. */
    public static boolean fits(ColumnInput part, int[] slots, int width) {
        long size = width;
        for (int slot : slots) size *= part.kind(slot);
        return size <= 4096;
    }

    public static void scanFlat(Loop loop, ColumnInput part, int[] slots,
            ColumnFilter[] tests, int[] keyColumns, int[] keySlots,
            GroupedAggregate output, IFn check, int[] positions, int width) {
        var state = partition(part, keyColumns, keySlots, output, null);
        double[] sums = new double[state.groups.length * width];
        state.totals = sums;
        state.run(loop, part, slots, tests, check);
        for (int id = 0; id < state.groups.length; id++) {
            Group group = state.groups[id];
            if (group == null) continue;
            int base = id * width;
            group.countMatches((long) sums[base]);
            for (int i = 0; i < positions.length; i++) {
                if (positions[i] != 0)
                    group.addDouble(i, sums[base + positions[i]]);
            }
        }
    }

    /** Check the dictionary workspace before generating the loop. */
    public static boolean supported(ColumnInput part, int[] keySlots) {
        if (keySlots.length > 2) return false;
        int width = keySlots.length > 0 ? part.kind(keySlots[0]) : 1;
        int stride = keySlots.length > 1 ? part.kind(keySlots[1]) : 1;
        return width > 0 && stride > 0 && (long) width * stride <= 65536;
    }

    public static void scan(Loop loop, ColumnInput part, int[] slots,
            ColumnFilter[] tests, int[] keyColumns, int[] keySlots,
            GroupedAggregate output, IFn check) {
        partition(part, keyColumns, keySlots, output, null)
            .run(loop, part, slots, tests, check);
    }

    static ColumnAggregate partition(ColumnInput part, int[] keyColumns,
            int[] keySlots, GroupedAggregate output, ColumnLookupJoin lookup) {
        // Only dictionary keys require physical slots in the scan block.
        if (keySlots == null && keyColumns.length == 1)
            return new ColumnAggregate(output, keyColumns, null, 0, 1, lookup);
        if (keyColumns.length != keySlots.length || !supported(part, keySlots))
            throw new IllegalArgumentException("Invalid column reduction");
        int width = keySlots.length > 0 ? part.kind(keySlots[0]) : 1;
        int stride = keySlots.length > 1 ? part.kind(keySlots[1]) : 1;
        return new ColumnAggregate(output, keyColumns, keySlots,
                                   width * stride, stride, lookup);
    }

    /** Reuse the same build and aggregate across all fact partitions. */
    public static void join(Loop loop, ColumnInput[] parts, int[] slots,
            ColumnFilter[] tests, ColumnLookupJoin lookup, int[] keys,
            int[] keySlots,
            GroupedAggregate output, IFn check) {
        for (ColumnInput part : parts)
            partition(part, keys, keySlots, output, lookup)
                .run(loop, part, slots, tests, check);
    }

    private void run(Loop loop, ColumnInput part, int[] slots,
                     ColumnFilter[] tests, IFn check) {
        var filter = new ColumnFilter.Selection(part, slots, tests);
        for (int i = 0; i < part.blockCount(); i++) {
            check.invoke();
            Batch batch = filter.batch(part.block(i));
            if (batch != null) loop.reduce(batch, this);
        }
        check.invoke();
    }
}
