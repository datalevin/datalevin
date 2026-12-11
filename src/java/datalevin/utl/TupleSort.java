/*
 * Copyright (c) Huahai Yang. All rights reserved.
 * The use and distribution terms for this software are covered by the
 * Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0).
 */
package datalevin.utl;

import clojure.lang.RT;

import java.util.Comparator;
import java.util.List;
import java.util.RandomAccess;

/** Stable signed-long ordering for native entity and value scan tuples. */
public final class TupleSort {
    private static final int PRIMITIVE_MIN_SIZE = 256;
    private static final int MAX_RADIX_BITS = 12;

    private TupleSort() {}

    /**
     * Sort in place, preserving tuple identity and the input order of equal
     * keys. Keys are read once into a primitive array. Keys spanning no more
     * values than there are tuples use a counting sort; wider spans use an
     * LSD radix sort over the key offset packed with the tuple index.
     */
    public static void sortByLong(List<Object[]> tuples, int column) {
        int size = tuples.size();
        if (size < 2) return;
        if (size < PRIMITIVE_MIN_SIZE || !(tuples instanceof RandomAccess)) {
            comparisonSort(tuples, column);
            return;
        }

        long[] keys = new long[size];
        long previous = RT.longCast(tuples.get(0)[column]);
        keys[0] = previous;
        long minimum = previous;
        long maximum = previous;
        boolean ordered = true;
        for (int i = 1; i < size; i++) {
            long key = RT.longCast(tuples.get(i)[column]);
            keys[i] = key;
            ordered &= previous <= key;
            minimum = Math.min(minimum, key);
            maximum = Math.max(maximum, key);
            previous = key;
        }
        if (ordered) return;

        // A difference larger than Long.MAX_VALUE wraps negative.
        long span = maximum - minimum;
        if (span < 0) {
            comparisonSort(tuples, column);
            return;
        }
        Object[] input = tuples.toArray();
        if (span < size) {
            countingSort(tuples, input, keys, minimum, (int) span + 1);
            return;
        }
        int indexBits = 64 - Long.numberOfLeadingZeros(size - 1);
        int keyBits = 64 - Long.numberOfLeadingZeros(span);
        if (indexBits + keyBits > 63) {
            comparisonSort(tuples, column);
            return;
        }
        radixSort(tuples, input, keys, minimum, indexBits, keyBits);
    }

    private static void comparisonSort(List<Object[]> tuples, int column) {
        tuples.sort(Comparator.comparingLong(t -> RT.longCast(t[column])));
    }

    private static void countingSort(List<Object[]> tuples, Object[] input,
                                     long[] keys, long minimum, int buckets) {
        int size = keys.length;
        int[] positions = new int[buckets];
        for (int i = 0; i < size; i++) positions[(int) (keys[i] - minimum)]++;
        int offset = 0;
        for (int b = 0; b < buckets; b++) {
            int count = positions[b];
            positions[b] = offset;
            offset += count;
        }
        Object[] sorted = new Object[size];
        for (int i = 0; i < size; i++) {
            sorted[positions[(int) (keys[i] - minimum)]++] = input[i];
        }
        for (int i = 0; i < size; i++) tuples.set(i, (Object[]) sorted[i]);
    }

    private static void radixSort(List<Object[]> tuples, Object[] input,
                                  long[] keys, long minimum, int indexBits,
                                  int keyBits) {
        int size = keys.length;
        // The tuple index in the low bits keeps equal keys in input order.
        long[] packed = keys;
        for (int i = 0; i < size; i++) {
            packed[i] = ((keys[i] - minimum) << indexBits) | i;
        }
        long[] buffer = new long[size];
        // Spread the key bits evenly over the fewest passes.
        int passes = (keyBits + MAX_RADIX_BITS - 1) / MAX_RADIX_BITS;
        int digitBits = (keyBits + passes - 1) / passes;
        int radix = 1 << digitBits;
        int mask = radix - 1;
        int[] counts = new int[radix];
        for (int shift = indexBits; shift < indexBits + keyBits;
             shift += digitBits) {
            java.util.Arrays.fill(counts, 0);
            for (int i = 0; i < size; i++) {
                counts[(int) (packed[i] >>> shift) & mask]++;
            }
            int offset = 0;
            for (int b = 0; b < radix; b++) {
                int count = counts[b];
                counts[b] = offset;
                offset += count;
            }
            for (int i = 0; i < size; i++) {
                long value = packed[i];
                buffer[counts[(int) (value >>> shift) & mask]++] = value;
            }
            long[] swap = packed;
            packed = buffer;
            buffer = swap;
        }
        long indexMask = (1L << indexBits) - 1;
        for (int i = 0; i < size; i++) {
            tuples.set(i, (Object[]) input[(int) (packed[i] & indexMask)]);
        }
    }
}
