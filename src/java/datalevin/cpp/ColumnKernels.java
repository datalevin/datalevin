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
import datalevin.utl.GroupedAggregate;
import java.lang.invoke.MethodHandle;

/** Optional block operations. Never retain a borrowed column across calls. */
public final class ColumnKernels {
    private ColumnKernels() {}

    private static final MethodHandle MEMBER = Util.find(
        "dtlv_column_member", int.class, int.class, long[].class, long.class,
        long[].class, int.class, int[].class);
    private static final MethodHandle INTERSECT = Util.find(
        "dtlv_column_intersection", int.class, long[].class, long[].class,
        int.class, int.class);
    private static final MethodHandle REDUCE = Util.find(
        "dtlv_column_reduce", int.class, int.class, double[].class,
        double[].class, double.class, double.class, double.class,
        double[].class, double[].class, byte[].class, short[].class,
        boolean[].class, int.class);

    public static boolean reductionAvailable() { return REDUCE != null; }
    public static boolean membershipAvailable() { return MEMBER != null; }
    public static boolean intersectionAvailable() { return INTERSECT != null; }

    private static int checked(int n) {
        if (n < 0) throw new IllegalStateException("Invalid column block");
        return n;
    }

    /** Both inputs already use the same bit origin. Ignore trailing words. */
    public static long intersectionCount(long[] a, long[] b) {
        int n = Math.min(a.length, b.length);
        long count = 0;
        if (INTERSECT == null || n < 64) {
            for (int i = 0; i < n; i++) count += Long.bitCount(a[i] & b[i]);
        } else {
            for (int i = 0; i < n;) {
                int size = Math.min(ColumnInput.ROWS, n - i);
                try {
                    int hits = (int) INTERSECT.invokeExact(a, b, i, size);
                    count += checked(hits);
                } catch (Throwable e) {
                    throw Util.nativeFailure(e, "Native intersection failed");
                }
                i += size;
            }
        }
        return count;
    }

    /** Select a full vector. Subsequent predicates can compact in place. */
    static int member(long[] ids, int n, long first, long[] words, int[] rows) {
        if (n > ids.length || n > rows.length)
            throw new IllegalArgumentException("Short membership buffer");
        try {
            return checked((int) MEMBER.invokeExact(
                n, ids, first, words, words.length, rows));
        } catch (Throwable e) {
            throw Util.nativeFailure(e, "Native membership failed");
        }
    }

    /** Physical slots of a scalar range reduction validated by the binder. */
    public record Reduction(int x, int y, int factor, double lo, double hi,
                            double limit, int dictionary,
                            ColumnFilter[] predicates) {
        public long scan(ColumnInput part, GroupedAggregate output, IFn check) {
            boolean[] mask = null;
            if (dictionary >= 0) {
                for (var test : predicates)
                    mask = test.dictionaryMask(part, dictionary, mask);
            }
            double[] sum = factor < 0 ? null : new double[1];
            long count = 0;
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                var block = part.block(b);
                int n = block.size;
                double[] a = (double[]) block.vector(x);
                double[] v = (double[]) block.vector(y);
                double[] p = sum == null ? null
                    : (double[]) block.vector(factor);
                Object codes = mask == null ? null : block.vector(dictionary);
                byte[] small = codes instanceof byte[] c ? c : null;
                short[] wide = codes instanceof short[] c ? c : null;
                if (n > a.length || n > v.length ||
                    (p != null && n > p.length) ||
                    (mask != null && n > (small == null
                        ? wide.length : small.length)))
                    throw new IllegalArgumentException("Short column vector");
                try {
                    count += checked((int) REDUCE.invokeExact(
                        n, a, v, lo, hi, limit, p, sum, small, wide,
                        mask, mask == null ? 0 : mask.length));
                } catch (Throwable e) {
                    throw Util.nativeFailure(e, "Native reduction failed");
                }
            }
            check.invoke();
            if (sum != null && count > 0) {
                var group = output.beginRow(new Object[0]);
                group.countMatches(count);
                group.addDouble(0, sum[0]);
            }
            return count;
        }
    }
}
