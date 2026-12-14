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
import static datalevin.cpp.ColumnInput.ROWS;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;

/** Ordinary single-long-key join with a borrowed columnar right input. */
public final class ColumnHashJoin {
    private ColumnHashJoin() {}

    /** Decline before the first output if the tuple contract does not hold. */
    public static boolean join(List<Object[]> left, int width, int leftKey,
            ColumnInput[] right, int[] slots, int rightKey,
            Collection<Object[]> sink, IFn check) {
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

        Block[] blocks = new Block[(int) count];
        int n = 0;
        for (ColumnInput part : right)
            for (int i = 0; i < part.blockCount(); i++)
                blocks[n++] = part.block(i);

        // Match the row join's build side and insertion order. Links are
        // one-based with zero for a miss. Insert backwards to prepend.
        boolean buildLeft = left.size() < rows;
        LongIntHashMap heads = new LongIntHashMap();
        int[] next = new int[buildLeft ? left.size() : n * ROWS];
        int key = slots[rightKey];
        int emitted = 0;
        if (buildLeft) {
            for (int i = left.size() - 1; i >= 0; i--) {
                if (i % ROWS == 0) check.invoke();
                long k = (long) left.get(i)[leftKey];
                next[i] = heads.get(k);
                heads.put(k, i + 1);
            }
            for (Block block : blocks) {
                check.invoke();
                for (int i = 0; i < block.size; i++) {
                    int p = heads.get(block.longValue(key, i));
                    while (p != 0) {
                        if (emitted++ % ROWS == 0) check.invoke();
                        emit(left.get(p - 1), block, i, slots, rightKey, sink);
                        p = next[p - 1];
                    }
                }
            }
        } else {
            for (int b = n - 1; b >= 0; b--) {
                check.invoke();
                Block block = blocks[b];
                for (int i = block.size - 1; i >= 0; i--) {
                    long k = block.longValue(key, i);
                    int pos = b * ROWS + i;
                    next[pos] = heads.get(k);
                    heads.put(k, pos + 1);
                }
            }
            for (int i = 0; i < left.size(); i++) {
                if (i % ROWS == 0) check.invoke();
                Object[] row = left.get(i);
                int p = heads.get((long) row[leftKey]);
                while (p != 0) {
                    if (emitted++ % ROWS == 0) check.invoke();
                    int pos = p - 1;
                    emit(row, blocks[pos / ROWS], pos % ROWS, slots,
                         rightKey, sink);
                    p = next[pos];
                }
            }
        }
        check.invoke();
        return true;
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
