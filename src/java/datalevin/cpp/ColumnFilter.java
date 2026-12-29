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
import java.util.Arrays;
import org.roaringbitmap.longlong.Roaring64Bitmap;

/** A literal comparison or domain test on one logical input position. */
public record ColumnFilter(int position, String op, Object bound) {
    private record Domain(long first, long[] words) {
        boolean contains(long value) {
            long k = value - first;
            long word = k >>> 6;
            return word < words.length && (words[(int) word] & (1L << k)) != 0;
        }
    }

    /** Expand a compact, bounded domain once for all scan workers. */
    public static ColumnFilter member(int position, Roaring64Bitmap domain,
                                      IFn check) {
        long first = domain.first();
        int end = Math.toIntExact(domain.last() - first);
        if (end < 0) throw new ArithmeticException("Domain span overflow");
        long[] words = new long[(end >>> 6) + 1];
        var keys = domain.getLongIterator();
        int n = 0;
        while (keys.hasNext()) {
            if (n++ % ROWS == 0) check.invoke();
            int k = Math.toIntExact(keys.next() - first);
            words[k >>> 6] |= 1L << k;
        }
        return new ColumnFilter(position, "in", new Domain(first, words));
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

    boolean[] dictionaryMask(ColumnInput input, int slot, boolean[] prior) {
        boolean[] mask = prior == null ? new boolean[input.kind(slot)] : prior;
        for (int k = 0; k < mask.length; k++) {
            String value = input.dictionaryValue(slot, k);
            if (value == null) break;
            mask[k] = (prior == null || mask[k])
                && accepts(value.compareTo((String) bound));
        }
        return mask;
    }

    /** Bind dictionaries once per partition. Compact offsets in scan order. */
    static final class Selection {
        final int[] rows;
        private final int[] slots;
        private final byte[] keep;
        private final ColumnFilter[] tests;
        private final boolean[][] masks;

        Selection(ColumnInput input, int[] sources, ColumnFilter[] tests) {
            this(input, sources, tests, false);
        }

        Selection(ColumnInput input, int[] sources, ColumnFilter[] tests,
                  boolean countOnly) {
            this.tests = tests;
            boolean ranges = tests.length >= (countOnly ? 1 : 2);
            for (var test : tests) {
                ranges &= switch (test.op) {
                    case "<", "<=", ">", ">=" -> true;
                    default -> false;
                };
            }
            keep = ranges ? new byte[ROWS] : null;
            rows = ranges && countOnly ? null : new int[ROWS];
            // An unfiltered batch borrows the identity selection.
            if (tests.length == 0)
                for (int i = 0; i < rows.length; i++) rows[i] = i;
            slots = new int[tests.length];
            masks = new boolean[tests.length][];
            for (int j = 0; j < tests.length; j++) {
                ColumnFilter test = tests[j];
                int slot = slots[j] = sources[test.position];
                int capacity = input.kind(slot);
                if (test.bound instanceof Double && capacity != DOUBLE)
                    throw new IllegalArgumentException(
                        "Double predicate requires a double column");
                if (capacity <= 0) continue;
                boolean reuse = ranges && j > 0 && slot == slots[j - 1];
                masks[j] = test.dictionaryMask(
                    input, slot, reuse ? masks[j - 1] : null);
            }
        }

        /** Borrow matching offsets until the next block, skipping misses. */
        Batch batch(Block block) {
            int size = select(block);
            return size == 0 ? null : new Batch(block, rows, size);
        }

        /**
         * Intersect literal tests in a block-local mask. Only the final
         * pass compacts row offsets, and plain counts need no offsets.
         */
        private int intersect(Block block) {
            int n = block.size;
            Arrays.fill(keep, 0, n, (byte) 1);
            for (int j = 0; j < tests.length; j++) {
                int slot = slots[j];
                if (masks[j] != null) {
                    if (j > 0 && masks[j] == masks[j - 1]) continue;
                    boolean[] mask = masks[j];
                    for (int i = 0; i < n; i++)
                        keep[i] &= mask[block.code(slot, i)] ? 1 : 0;
                    continue;
                }
                ColumnFilter test = tests[j];
                // Negate strict order for inclusive comparisons. NaNs
                // and both signed zeros compare as ties in the row VM.
                int pass = test.op.endsWith("=") ? 0 : 1;
                int fail = 1 - pass;
                boolean lt = test.op.equals("<") || test.op.equals(">=");
                if (test.bound instanceof Double v) {
                    double[] values = (double[]) block.vector(slot);
                    if (lt) {
                        for (int i = 0; i < n; i++)
                            keep[i] &= values[i] < v ? pass : fail;
                    } else {
                        for (int i = 0; i < n; i++)
                            keep[i] &= values[i] > v ? pass : fail;
                    }
                } else {
                    long v = (long) test.bound;
                    if (lt) {
                        for (int i = 0; i < n; i++)
                            keep[i] &= block.longValue(slot, i) < v
                                ? pass : fail;
                    } else {
                        for (int i = 0; i < n; i++)
                            keep[i] &= block.longValue(slot, i) > v
                                ? pass : fail;
                    }
                }
            }
            int m = 0;
            if (rows == null) {
                for (int i = 0; i < n; i++) m += keep[i];
            } else {
                for (int i = 0; i < n; i++) {
                    rows[m] = i;
                    m += keep[i];
                }
            }
            return m;
        }

        int select(Block block) {
            if (keep != null) return intersect(block);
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
                    if (j == 0 && slot >= 0 &&
                        ColumnKernels.membershipAvailable()) {
                        n = ColumnKernels.member((long[]) block.vector(slot),
                                                 n, domain.first,
                                                 domain.words, rows);
                        continue;
                    }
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
