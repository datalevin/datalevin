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

import static datalevin.cpp.ColumnInput.*;
import clojure.lang.IFn;
import java.util.BitSet;
import org.roaringbitmap.longlong.Roaring64Bitmap;

/** A literal comparison or domain test on one logical input position. */
public record ColumnFilter(int position, String op, Object bound) {
    private record Domain(long first, long last, BitSet bits) {
        boolean contains(long value) {
            return value >= first && value <= last
                && bits.get((int) (value - first));
        }
    }

    /** Expand a compact, bounded domain once for all scan workers. */
    public static ColumnFilter member(int position, Roaring64Bitmap domain,
                                      IFn check) {
        long first = domain.first();
        long last = domain.last();
        BitSet bits = new BitSet(Math.toIntExact(last - first + 1));
        var keys = domain.getLongIterator();
        int n = 0;
        while (keys.hasNext()) {
            if (n++ % ROWS == 0) check.invoke();
            bits.set(Math.toIntExact(keys.next() - first));
        }
        return new ColumnFilter(position, "in", new Domain(first, last, bits));
    }

    private boolean accepts(int order) {
        return switch (op) {
            case "=" -> order == 0;
            case "<" -> order < 0;
            case "<=" -> order <= 0;
            case ">" -> order > 0;
            case ">=" -> order >= 0;
            default -> throw new IllegalArgumentException(op);
        };
    }

    /** Bind dictionaries once per partition. Compact offsets in scan order. */
    static final class Selection {
        final int[] rows = new int[ROWS];
        private final int[] slots;
        private final ColumnFilter[] tests;
        private final boolean[][] masks;

        Selection(ColumnInput input, int[] sources, ColumnFilter[] tests) {
            this.tests = tests;
            // An unfiltered batch borrows the identity selection.
            if (tests.length == 0)
                for (int i = 0; i < rows.length; i++) rows[i] = i;
            slots = new int[tests.length];
            masks = new boolean[tests.length][];
            for (int j = 0; j < tests.length; j++) {
                ColumnFilter test = tests[j];
                int slot = slots[j] = sources[test.position];
                int capacity = input.kind(slot);
                if (capacity <= 0) continue;
                boolean[] mask = new boolean[capacity];
                masks[j] = mask;
                for (int k = 0; k < capacity; k++) {
                    String value = input.dictionaryValue(slot, k);
                    if (value == null) break;
                    int cmp = value.compareTo((String) test.bound);
                    mask[k] = test.accepts(cmp);
                }
            }
        }

        /** Borrow matching offsets until the next block, skipping misses. */
        Batch batch(Block block) {
            int size = select(block);
            return size == 0 ? null : new Batch(block, rows, size);
        }

        int select(Block block) {
            int n = block.size;
            for (int j = 0; j < tests.length && n > 0; j++) {
                int slot = slots[j];
                ColumnFilter test = tests[j];
                int m = 0;
                if (masks[j] != null) {
                    boolean[] mask = masks[j];
                    for (int k = 0; k < n; k++) {
                        int i = j == 0 ? k : rows[k];
                        rows[m] = i;
                        m += mask[block.code(slot, i)] ? 1 : 0;
                    }
                } else if (test.bound instanceof Domain domain) {
                    for (int k = 0; k < n; k++) {
                        int i = j == 0 ? k : rows[k];
                        rows[m] = i;
                        m += domain.contains(block.longValue(slot, i)) ? 1 : 0;
                    }
                } else if (test.bound instanceof Long v) {
                    for (int k = 0; k < n; k++) {
                        int i = j == 0 ? k : rows[k];
                        rows[m] = i;
                        int cmp = Long.compare(block.longValue(slot, i), v);
                        m += test.accepts(cmp) ? 1 : 0;
                    }
                } else {
                    double v = (double) test.bound;
                    for (int k = 0; k < n; k++) {
                        int i = j == 0 ? k : rows[k];
                        double x = block.doubleValue(slot, i);
                        rows[m] = i;
                        // The JVM row program treats NaN and signed zero
                        // as ties for the four order comparisons.
                        m += test.accepts(x < v ? -1 : x > v ? 1 : 0) ? 1 : 0;
                    }
                }
                n = m;
            }
            return n;
        }
    }
}
