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
import static datalevin.cpp.ColumnInput.ROWS;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;

/** Single-long-key join with a borrowed columnar right input. */
public final class ColumnHashJoin {
    private final List<Object[]> left;
    private final int leftKey, rightKey, key;
    private final int[] slots;
    private final Collection<Object[]> sink;
    private final IFn check;
    private final LongIntHashMap heads = new LongIntHashMap();
    private int[] next;
    private int emitted;

    private ColumnHashJoin(List<Object[]> left, int leftKey, int[] slots,
                           int rightKey, Collection<Object[]> sink, IFn check) {
        this.left = left;
        this.leftKey = leftKey;
        this.slots = slots;
        this.rightKey = rightKey;
        this.key = slots[rightKey];
        this.sink = sink;
        this.check = check;
    }

    public static boolean join(List<Object[]> left, int width, int leftKey,
            ColumnInput[] right, int[] slots, int rightKey,
            Collection<Object[]> sink, IFn check) {
        return join(left, width, leftKey, right, slots, rightKey,
                    null, sink, check);
    }

    /** Decline before the first output if the tuple contract does not hold. */
    public static boolean join(List<Object[]> left, int width, int leftKey,
            ColumnInput[] right, int[] slots, int rightKey,
            ColumnFilter[] tests, Collection<Object[]> sink, IFn check) {
        long rows = 0;
        long count = 0;
        for (ColumnInput part : right) {
            if (part.kind(slots[rightKey]) != ColumnInput.LONG) return false;
            rows += part.size();
            count += part.blockCount();
        }
        if (count * ROWS > Integer.MAX_VALUE) return false;
        for (int i = 0; i < left.size(); i++) {
            if (i % ROWS == 0) check.invoke();
            Object[] tuple = left.get(i);
            if (tuple.length != width || !(tuple[leftKey] instanceof Long))
                return false;
        }

        var join = new ColumnHashJoin(left, leftKey, slots, rightKey,
                                      sink, check);
        if (tests != null && tests.length != 0) {
            join.selected(right, tests);
        } else if (left.size() < rows) {
            join.buildLeft();
            for (ColumnInput part : right) {
                for (int b = 0; b < part.blockCount(); b++) {
                    check.invoke();
                    Block block = part.block(b);
                    join.probe(block, null, block.size);
                }
            }
        } else {
            Block[] blocks = new Block[(int) count];
            int n = 0;
            for (ColumnInput part : right)
                for (int b = 0; b < part.blockCount(); b++)
                    blocks[n++] = part.block(b);
            join.buildRight(blocks, null);
        }
        check.invoke();
        return true;
    }

    /** Preserve build choice, including right-side ties, without a rescan. */
    private void selected(ColumnInput[] parts, ColumnFilter[] tests) {
        var pending = new ArrayList<Batch>();
        int hits = 0;
        for (ColumnInput part : parts) {
            var filter = new ColumnFilter.Selection(part, slots, tests);
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                Batch batch = filter.batch(part.block(b));
                if (batch == null) continue;
                if (next == null) {
                    hits += batch.size();
                    if (hits <= left.size()) {
                        pending.add(batch.retain());
                        continue;
                    }
                    // No later match can change the build side now.
                    buildLeft();
                    for (Batch saved : pending) {
                        check.invoke();
                        probe(saved.block(), saved.rows(), saved.size());
                    }
                    pending.clear();
                }
                probe(batch.block(), batch.rows(), batch.size());
            }
        }
        if (next != null || hits == 0) return;

        // Pack only selected positions, in order, for the smaller build.
        Block[] blocks = new Block[pending.size()];
        int[] positions = new int[hits];
        int n = 0;
        for (int b = 0; b < blocks.length; b++) {
            check.invoke();
            Batch batch = pending.get(b);
            blocks[b] = batch.block();
            for (int j = 0; j < batch.size(); j++)
                positions[n++] = b * ROWS + batch.rows()[j];
        }
        buildRight(blocks, positions);
    }

    // One-based links with zero for a miss. Prepend in reverse input order.
    private void buildLeft() {
        next = new int[left.size()];
        for (int i = left.size() - 1; i >= 0; i--) {
            if (i % ROWS == 0) check.invoke();
            long k = (long) left.get(i)[leftKey];
            next[i] = heads.get(k);
            heads.put(k, i + 1);
        }
    }

    private void probe(Block block, int[] offsets, int n) {
        for (int j = 0; j < n; j++) {
            int i = offsets == null ? j : offsets[j];
            int p = heads.get(block.longValue(key, i));
            while (p != 0) {
                if (emitted++ % ROWS == 0) check.invoke();
                emit(left.get(p - 1), block, i, slots, rightKey, sink);
                p = next[p - 1];
            }
        }
    }

    private void buildRight(Block[] blocks, int[] positions) {
        next = new int[positions == null ? blocks.length * ROWS
                                         : positions.length];
        if (positions == null) {
            for (int b = blocks.length - 1; b >= 0; b--) {
                check.invoke();
                Block block = blocks[b];
                for (int i = block.size - 1; i >= 0; i--)
                    insert(block, i, b * ROWS + i);
            }
        } else {
            for (int j = positions.length - 1; j >= 0; j--) {
                if (j % ROWS == 0) check.invoke();
                int pos = positions[j];
                insert(blocks[pos / ROWS], pos % ROWS, j);
            }
        }
        for (int i = 0; i < left.size(); i++) {
            if (i % ROWS == 0) check.invoke();
            Object[] row = left.get(i);
            int p = heads.get((long) row[leftKey]);
            while (p != 0) {
                if (emitted++ % ROWS == 0) check.invoke();
                int pos = positions == null ? p - 1 : positions[p - 1];
                emit(row, blocks[pos / ROWS], pos % ROWS, slots,
                     rightKey, sink);
                p = next[p - 1];
            }
        }
    }

    private void insert(Block block, int i, int index) {
        long k = block.longValue(key, i);
        next[index] = heads.get(k);
        heads.put(k, index + 1);
    }

    private static void emit(Object[] left, Block block, int i, int[] slots,
                             int key, Collection<Object[]> sink) {
        int dest = left.length;
        Object[] row = Arrays.copyOf(left, dest + slots.length - 1,
                                     Object[].class);
        for (int j = 0; j < slots.length; j++)
            if (j != key) row[dest++] = block.value(slots[j], i);
        sink.add(row);
    }
}
