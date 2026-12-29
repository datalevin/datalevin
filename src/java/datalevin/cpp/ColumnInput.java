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
import datalevin.cpp.EavProjection.DoubleCell;
import java.util.Arrays;
import java.util.Date;
import java.util.Objects;

/**
 * Read-only partition borrowed under a snapshot lease. Slots are physical,
 * dictionary codes are partition-local, and row offsets are block-local.
 * Only a consecutive run can supply an implicit entity slot.
 */
public interface ColumnInput {
    int ROWS = 4096;
    int LONG = -1;
    int DOUBLE = -2;
    int INSTANT = -3;
    int OBJECT = -4;
    int ENTITY = -1;

    long size();
    boolean dense();
    int blockCount();
    Block block(int index);
    /** A negative type tag or the capacity of a string dictionary. */
    int kind(int slot);
    String dictionaryValue(int slot, int code);

    /**
     * Selected rows of a block passed between operators. Only the first
     * size offsets are live. Consume offsets synchronously. A retained
     * row location may borrow its immutable block until the lease ends.
     * A joined batch pairs rows[i] in block with hits[i] in build. Both
     * position vectors can repeat and are borrowed for the same interval.
     */
    record Batch(Block block, int[] rows, int size, ColumnBuild build,
                 int[] hits) {
        public Batch(Block block, int[] rows, int size) {
            this(block, rows, size, null, null);
        }

        /** Keep live offsets across the next selection under the same lease. */
        Batch retain() {
            return new Batch(block, Arrays.copyOf(rows, size), size, build,
                             hits == null ? null : Arrays.copyOf(hits, size));
        }
    }

    /** Borrow vectors without exposing writable arrays or unused capacity. */
    final class Block {
        private final int[] layout;
        private final String[][] strings;
        private final boolean dense;
        private final Object[] vectors;
        private final long first;
        public final int size;

        Block(int[] layout, String[][] strings, Object[] vectors,
              boolean dense, long first, int size) {
            this.layout = layout;
            this.strings = strings;
            this.dense = dense;
            this.vectors = vectors;
            this.first = first;
            this.size = size;
        }

        // Package-only access for synchronous, read-only block operations.
        Object vector(int slot) { return vectors[slot]; }

        public int width() { return layout.length; }

        /** Append a newly owned vector without copying the input columns. */
        Block appendLong(long[] values) {
            int n = width();
            int[] kinds = Arrays.copyOf(layout, n + 1);
            Object[] columns = Arrays.copyOf(vectors, n + 1);
            kinds[n] = LONG;
            columns[n] = values;
            return new Block(kinds, strings, columns, dense, first, size);
        }

        /** Integer, reference or epoch millisecond value. */
        public long longValue(int slot, int row) {
            Objects.checkIndex(row, size);
            if (slot != ENTITY) return ((long[]) vectors[slot])[row];
            if (!dense) throw new IllegalStateException("Sparse IDs");
            return first + row;
        }

        public double doubleValue(int slot, int row) {
            return ((double[]) vectors[slot])[Objects.checkIndex(row, size)];
        }

        public int code(int slot, int row) {
            Objects.checkIndex(row, size);
            Object v = vectors[slot];
            return v instanceof byte[] bytes
                ? bytes[row] & 255 : ((short[]) v)[row] & 65535;
        }

        public Object value(int slot, int row) {
            return switch (slot == ENTITY ? LONG : layout[slot]) {
                case LONG -> longValue(slot, row);
                case INSTANT -> new Date(longValue(slot, row));
                case DOUBLE -> doubleValue(slot, row);
                case OBJECT -> ((Object[]) vectors[slot])[
                    Objects.checkIndex(row, size)];
                default -> strings[slot][code(slot, row)];
            };
        }
    }

    /** Replay physical slots in original order, using the caller's scratch. */
    void fold(int[] sources, int[] columns, Object[] row, IFn consume,
              IFn check);

    /** Assemble selected rows, optionally synthesizing dense entity IDs. */
    default void fold(int[] sources, int[] columns, Object[] row, IFn consume,
                      IFn check, ColumnFilter[] filters) {
        boolean filtered = filters != null && filters.length > 0;
        if (!filtered) {
            boolean physical = true;
            for (int slot : sources) physical &= slot != ENTITY;
            if (physical) {
                fold(sources, columns, row, consume, check);
                return;
            }
        }
        DoubleCell[] cells = new DoubleCell[sources.length];
        for (int j = 0; j < sources.length; j++) {
            if (row[columns[j]] instanceof DoubleCell cell) cells[j] = cell;
        }
        ColumnFilter.Selection selection = filtered
            ? new ColumnFilter.Selection(this, sources, filters) : null;
        for (int b = 0; b < blockCount(); b++) {
            check.invoke();
            Block block = block(b);
            int n = filtered ? selection.select(block) : block.size;
            for (int at = 0; at < n; at++) {
                int i = filtered ? selection.rows[at] : at;
                for (int j = 0; j < sources.length; j++) {
                    int c = sources[j];
                    int dest = columns[j];
                    DoubleCell cell = cells[j];
                    if (cell != null && kind(c) == DOUBLE) {
                        cell.value = block.doubleValue(c, i);
                        row[dest] = cell;
                    } else row[dest] = block.value(c, i);
                }
                consume.invoke(row);
            }
        }
        check.invoke();
    }
}
