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

import java.lang.invoke.MethodHandle;

/** Optional block operations. Never retain a borrowed column across calls. */
public final class ColumnKernels {
    private ColumnKernels() {}

    // Short bitmaps cost less to count on the JVM than to pass through JNI.
    private static final int MIN_INTERSECTION_WORDS = 88;

    private static final MethodHandle MEMBER = Util.find(
        "dtlv_column_member", int.class, int.class, long[].class, long.class,
        long[].class, int.class, int[].class);
    private static final MethodHandle INTERSECT = Util.find(
        "dtlv_column_intersection", int.class, long[].class, long[].class,
        int.class, int.class);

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
        if (INTERSECT == null || n < MIN_INTERSECTION_WORDS) {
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
}
