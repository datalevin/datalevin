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
import static datalevin.cpp.ColumnInput.*;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;

/**
 * Numeric build input. Physical slots are [entity, key, payload...].
 * The pair stream exposes [entity, payload...] since the key is already
 * available on the probe side. A position addresses a block and offset,
 * including the partially filled last block of each borrowed partition.
 */
public final class ColumnBuild {
    private final Block[] blocks;
    private final int[] slots;
    private final int[] types;
    private final int capacity;
    private final int size;
    private final byte[] complete;

    private ColumnBuild(Block[] blocks, int[] slots, int[] types, int n,
                        byte[] complete) {
        this.blocks = blocks;
        this.slots = slots;
        this.types = types;
        this.size = n;
        this.complete = complete;
        capacity = blocks.length == 1 ? n : blocks.length * ROWS;
    }

    /** Borrow only within the caller's snapshot lease. */
    public static ColumnBuild borrow(ColumnInput[] parts, int[] slots,
                                     int[] types, int limit, IFn check) {
        long n = 0, count = 0;
        if (slots.length != types.length) return null;
        for (ColumnInput part : parts) {
            for (int j = 0; j < slots.length; j++)
                if (part.kind(slots[j]) != types[j]) return null;
            n += part.size();
            count += part.blockCount();
        }
        if (n > limit || count * ROWS > Integer.MAX_VALUE) return null;
        Block[] blocks = new Block[(int) count];
        int i = 0;
        for (ColumnInput part : parts) {
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                blocks[i++] = part.block(b);
            }
        }
        return new ColumnBuild(blocks, slots, types, (int) n, null);
    }

    private static int physical(int slot) { return slot == 0 ? 0 : slot + 1; }

    public long longValue(int slot, int row) {
        int c = slots[physical(slot)];
        return blocks.length == 1 ? blocks[0].longValue(c, row)
            : blocks[row / ROWS].longValue(c, row % ROWS);
    }

    public double doubleValue(int slot, int row) {
        int c = slots[physical(slot)];
        return blocks.length == 1 ? blocks[0].doubleValue(c, row)
            : blocks[row / ROWS].doubleValue(c, row % ROWS);
    }

    public Object value(int slot, int row) {
        if (types[physical(slot)] == LONG) return longValue(slot, row);
        return doubleValue(slot, row);
    }

    /** Reverse insertion keeps each key's matches in entity order. */
    public ColumnExpansion expand(IFn check) {
        var out = new ColumnExpansion(this, size, capacity);
        for (int b = blocks.length - 1; b >= 0; b--) {
            Block block = blocks[b];
            for (int i = block.size - 1; i >= 0; i--) {
                if (i % ROWS == 0) check.invoke();
                if (complete == null || complete[i] == types.length)
                    out.insert(block.longValue(slots[1], i), b * ROWS + i);
            }
        }
        return out;
    }

    /** A unique path composes from the last attribute back to the first. */
    public ColumnLookupJoin lookup(ColumnLookupJoin suffix, boolean count,
                                   IFn check) {
        var out = new ColumnLookupJoin(size);
        for (Block block : blocks) {
            for (int i = 0; i < block.size; i++) {
                if (i % ROWS == 0) check.invoke();
                if (complete != null && complete[i] != types.length) continue;
                long key = block.longValue(slots[1], i);
                if (count) out.increment(key);
                else {
                    Long v = suffix == null ? Long.valueOf(key)
                        : suffix.lookup(key);
                    if (v != null && !out.insert(block.longValue(slots[0], i),
                                                 v)) return null;
                }
            }
        }
        return out;
    }

    /**
     * Invocation-local vectors filled by bounded AVE scans. The first
     * attribute establishes the row order. Remaining attributes arrive
     * in their own value order and must match the same entity.
     */
    public static final class Writer {
        private final int[] types;
        private final Object[] vectors;
        private final long[] ids, keys;
        private LongIntHashMap positions;
        private int[] offsets;
        private long low = Long.MAX_VALUE, high = Long.MIN_VALUE;
        private final byte[] complete;
        private final int size;

        public Writer(int[] types, int n) {
            this.types = types;
            size = n;
            vectors = new Object[types.length];
            vectors[0] = ids = new long[n];
            vectors[1] = keys = new long[n];
            complete = types.length > 2 ? new byte[n] : null;
            for (int j = 2; j < types.length; j++)
                vectors[j] = types[j] == DOUBLE ? new double[n] : new long[n];
        }

        /** Each AVE range owns a disjoint slice of the anchor. */
        public void putKey(int i, long entity, long key) {
            ids[i] = entity;
            keys[i] = key;
            if (complete != null) complete[i] = 2;
        }

        /** Index the anchor once for all subsequent attribute scans. */
        public void index(IFn check) {
            if (complete == null || size == 0) return;
            for (int i = 0; i < size; i++) {
                if (i % ROWS == 0) check.invoke();
                low = Math.min(low, ids[i]);
                high = Math.max(high, ids[i]);
            }
            if (high - low < size) offsets = new int[size];
            else positions = new LongIntHashMap(size);
            for (int i = 0; i < size; i++) {
                if (i % ROWS == 0) check.invoke();
                if (offsets != null) offsets[(int) (ids[i] - low)] = i + 1;
                else positions.put(ids[i], i + 1);
            }
        }

        private int position(long entity) {
            if (offsets != null)
                return entity < low || entity > high ? -1
                    : offsets[(int) (entity - low)] - 1;
            return positions == null ? -1 : positions.get(entity) - 1;
        }

        public void putLong(int column, long entity, long value) {
            int i = position(entity);
            if (i >= 0 && complete[i] == column) {
                ((long[]) vectors[column])[i] = value;
                complete[i]++;
            }
        }

        public void putDouble(int column, long entity, double value) {
            int i = position(entity);
            if (i >= 0 && complete[i] == column) {
                ((double[]) vectors[column])[i] = value;
                complete[i]++;
            }
        }

        /** Already joined fallback tuples need no entity index. */
        boolean putTuple(int i, Object[] row) {
            if (row.length != types.length || !(row[0] instanceof Long id)
                    || !(row[1] instanceof Long key))
                return false;
            putKey(i, id, key);
            for (int c = 2; c < types.length; c++) {
                if (types[c] == LONG && row[c] instanceof Long x)
                    ((long[]) vectors[c])[i] = x;
                else if (types[c] == DOUBLE && row[c] instanceof Double x)
                    ((double[]) vectors[c])[i] = x;
                else return false;
                complete[i]++;
            }
            return true;
        }

        public ColumnBuild finish() {
            int[] slots = new int[types.length];
            for (int i = 0; i < slots.length; i++) slots[i] = i;
            Block block = new Block(types, null, vectors, false, 0, size);
            return new ColumnBuild(new Block[]{block}, slots, types, size,
                                   complete);
        }
    }
}
