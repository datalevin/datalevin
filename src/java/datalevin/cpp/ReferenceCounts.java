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
import org.eclipse.collections.impl.map.mutable.primitive.LongLongHashMap;

/** Count facts by root, then count distinct roots and facts by owner. */
public final class ReferenceCounts {
    private ReferenceCounts() {}

    /** Find the first or last eligible entity in the ordered projection. */
    private static long bound(ColumnInput[] parts, int id, int date,
                              long low, long high, boolean first, IFn check) {
        for (int p = 0; p < parts.length; p++) {
            ColumnInput part = parts[first ? p : parts.length - p - 1];
            int n = part.blockCount();
            for (int b = 0; b < n; b++) {
                check.invoke();
                ColumnInput.Block block = part.block(first ? b : n - b - 1);
                for (int j = 0; j < block.size; j++) {
                    int i = first ? j : block.size - j - 1;
                    long t = block.longValue(date, i);
                    if (low <= t && t <= high) return block.longValue(id, i);
                }
            }
        }
        return -1;
    }

    /**
     * Both ends of each reference must be inside the inclusive window.
     * Entity bounds can prune blocks, but dates can have gaps in between.
     * Slots are entity, date, reference and owner, respectively.
     * Return the number of dated entities in the window.
     */
    public static long reduce(ColumnInput[] parts, int[] slots,
                              long low, long high, int estimate,
                              LongLongHashMap threads,
                              LongLongHashMap messages, IFn check) {
        int id = slots[0], date = slots[1], ref = slots[2], owner = slots[3];
        long min = bound(parts, id, date, low, high, true, check);
        if (min < 0) return 0;
        long max = bound(parts, id, date, low, high, false, check);
        LongLongHashMap counts = new LongLongHashMap(estimate);
        long matched = 0;
        for (ColumnInput part : parts) {
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                ColumnInput.Block block = part.block(b);
                if (block.longValue(id, block.size - 1) < min
                        || block.longValue(id, 0) > max) continue;
                for (int i = 0; i < block.size; i++) {
                    long time = block.longValue(date, i);
                    if (time < low || time > high) continue;
                    long root = block.longValue(ref, i);
                    matched++;
                    if (root >= min && root <= max) {
                        counts.addToValue(root, 1);
                    }
                }
            }
        }
        if (counts.isEmpty()) return matched;
        for (ColumnInput part : parts) {
            for (int b = 0; b < part.blockCount(); b++) {
                check.invoke();
                ColumnInput.Block block = part.block(b);
                if (block.longValue(id, block.size - 1) < min
                        || block.longValue(id, 0) > max) continue;
                for (int i = 0; i < block.size; i++) {
                    long time = block.longValue(date, i);
                    if (time < low || time > high) continue;
                    long key = block.longValue(id, i);
                    long hits = counts.get(key);
                    if (hits == 0) continue;
                    long author = block.longValue(owner, i);
                    threads.addToValue(author, 1);
                    messages.addToValue(author, hits);
                }
            }
        }
        return matched;
    }
}
