/*
 * Copyright (c) Huahai Yang. All rights reserved.
 * The use and distribution terms for this software are covered by the
 * Eclipse Public License 2.0 (https://opensource.org/license/epl-2-0)
 * which can be found in the file LICENSE at the root of this distribution.
 * By using this software in any fashion, you are agreeing to be bound by
 * the terms of this license.
 * You must not remove this notice.
 */
package datalevin.utl;

import clojure.lang.IPersistentCollection;
import org.eclipse.collections.api.iterator.LongIterator;
import org.eclipse.collections.api.set.primitive.LongSet;
import org.eclipse.collections.impl.map.mutable.primitive.LongLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.LongObjectHashMap;
import org.eclipse.collections.impl.set.mutable.primitive.LongHashSet;

import java.util.List;
import java.util.function.Consumer;
import java.util.function.Predicate;

/** Intersect the possible values of each variable under the current prefix. */
public final class GenericJoin {
    private GenericJoin() {}

    /** A negative parent denotes the domain of an as yet unbound edge. */
    public record Probe(int parent, LongObjectHashMap<LongHashSet> graph) {}

    private static final class Level {
        final Probe[] probes;
        final LongSet[] sets;
        LongIterator candidates;
        int driver;
        boolean repeated;

        Level(List<Probe> constraints, LongSet domain) {
            probes = constraints.toArray(Probe[]::new);
            sets = new LongSet[probes.length + (domain == null ? 0 : 1)];
            if (domain != null) sets[probes.length] = domain;
            for (int i = 0; i < probes.length; i++) {
                if (probes[i].parent < 0) sets[i] = probes[i].graph.keySet();
            }
        }

        boolean open(long[] row) {
            driver = sets.length > probes.length ? probes.length : 0;
            for (int i = 0; i < probes.length; i++) {
                Probe p = probes[i];
                if (p.parent >= 0) {
                    sets[i] = p.graph.get(row[p.parent]);
                    if (sets[i] == null) return false;
                }
                if (sets[i].size() < sets[driver].size()) driver = i;
            }
            candidates = sets[driver].longIterator();
            return true;
        }

        boolean accepts(long value) {
            for (int i = 0; i < sets.length; i++) {
                if (i != driver && !sets[i].contains(value)) return false;
            }
            return true;
        }

        boolean sameInputs(Level other) {
            if (probes.length != other.probes.length) return false;
            for (int i = 0; i < probes.length; i++) {
                Probe a = probes[i], b = other.probes[i];
                if (a.parent != b.parent || a.graph != b.graph) return false;
            }
            return true;
        }

        long count(long[] row, Runnable check) {
            if (!open(row)) return 0;
            if (sets.length == 1) return sets[0].size();
            long n = 0;
            int steps = 0;
            while (candidates.hasNext()) {
                if ((++steps & 4095) == 0) check.run();
                if (accepts(candidates.next())) n++;
            }
            return n;
        }
    }

    /**
     * Propagate multiplicities up to the last hop. The first adjacency
     * list already has distinct neighbors with multiplicity one.
     */
    private static LongLongHashMap extend(
            LongSet sources, LongLongHashMap weights,
            LongObjectHashMap<LongHashSet> graph, boolean distinct,
            Runnable check) {
        var next = new LongLongHashMap();
        int steps = 0;
        for (var it = sources.longIterator(); it.hasNext();) {
            if ((++steps & 4095) == 0) check.run();
            long x = it.next();
            LongSet ys = graph.get(x);
            if (ys == null) continue;
            long n = weights == null ? 1 : weights.get(x);
            for (var dest = ys.longIterator(); dest.hasNext();) {
                if ((++steps & 4095) == 0) check.run();
                long y = dest.next();
                next.put(y, distinct ? 1 : Math.addExact(next.get(y), n));
            }
        }
        return next;
    }

    /**
     * Advance the first path fully. Fold the second path's last hop
     * directly into the result instead of building another endpoint map.
     * Each path has at least two edges.
     */
    public static long joinPaths(
            List<LongObjectHashMap<LongHashSet>> left,
            List<LongObjectHashMap<LongHashSet>> right,
            boolean distinct, IPersistentCollection rows, Runnable check) {
        boolean same = left.size() == right.size();
        for (int i = 0; same && i < left.size(); i++) {
            same = left.get(i) == right.get(i);
        }
        long total = 0;
        var starts = left.get(0).keySet().longIterator();
        var closing = right.get(right.size() - 1);
        int steps = 0;
        while (starts.hasNext()) {
            check.run();
            long x = starts.next();
            LongSet bs = right.get(0).get(x);
            if (bs == null) continue;
            LongSet as = left.get(0).get(x);
            LongLongHashMap a = null;
            for (int i = 1; i < left.size() && !as.isEmpty(); i++) {
                a = extend(as, a, left.get(i), distinct, check);
                as = a.keySet();
            }
            if (as.isEmpty()) continue;
            if (same) {
                for (var it = as.longIterator(); it.hasNext();) {
                    if ((++steps & 4095) == 0) check.run();
                    long y = it.next();
                    if (rows != null) rows.cons(new Object[]{x, y});
                    long n = a.get(y);
                    total = Math.addExact(total, Math.multiplyExact(n, n));
                }
                continue;
            }
            LongLongHashMap b = null;
            for (int i = 1; i < right.size() - 1 && !bs.isEmpty(); i++) {
                b = extend(bs, b, right.get(i), distinct, check);
                bs = b.keySet();
            }
            for (var it = bs.longIterator(); it.hasNext();) {
                if ((++steps & 4095) == 0) check.run();
                long z = it.next();
                LongSet ends = closing.get(z);
                if (ends == null) continue;
                long n = b == null ? 1 : b.get(z);
                boolean swap = as.size() < ends.size();
                var candidates = (swap ? as : ends).longIterator();
                while (candidates.hasNext()) {
                    if ((++steps & 4095) == 0) check.run();
                    long y = candidates.next();
                    if (swap && !ends.contains(y)) continue;
                    long m = a.get(y);
                    if (m == 0) continue;
                    // Zero preserves the iterator while consuming this pair.
                    if (distinct) a.put(y, 0);
                    if (rows != null) rows.cons(new Object[]{x, y});
                    total = Math.addExact(total, Math.multiplyExact(n, m));
                }
            }
        }
        return total;
    }

    /** Project the current binding into the result set's column order. */
    public static Consumer<long[]> project(int[] columns,
                                           IPersistentCollection sink) {
        return row -> {
            Object[] tuple = new Object[columns.length];
            for (int i = 0; i < columns.length; i++) {
                tuple[i] = row[columns[i]];
            }
            sink.cons(tuple);
        };
    }

    /**
     * Walk a stack of variable bindings. The projected variables form a
     * prefix, so one complete witness is sufficient for each output row.
     * A null sink requests only the count of distinct projections.
     */
    public static long execute(List<List<Probe>> constraints, int width,
                               Consumer<long[]> sink, LongSet domain,
                               int filterDepth, Predicate<long[]> filter,
                               Runnable check) {
        Level[] levels = new Level[constraints.size()];
        int lastParent = filterDepth;
        for (int i = 0; i < levels.length; i++) {
            levels[i] = new Level(constraints.get(i), i == 0 ? domain : null);
            for (Probe p : levels[i].probes) {
                lastParent = Math.max(lastParent, p.parent);
            }
        }
        // Once every parent is bound, the remaining choices are independent.
        int split = sink == null && width == levels.length &&
                    lastParent < width - 2 ? lastParent : -1;
        // Adjacent independent variables with the same inputs have the
        // same number of choices for every prefix.
        if (split >= 0) {
            for (int i = split + 2; i < width; i++) {
                levels[i].repeated = levels[i].sameInputs(levels[i - 1]);
            }
        }
        long[] row = new long[levels.length];
        long count = 0;
        int steps = 0;
        int depth = 0;
        if (!levels[0].open(row)) return 0;
        while (depth >= 0) {
            if ((steps++ & 4095) == 0) check.run();
            Level level = levels[depth];
            if (!level.candidates.hasNext()) {
                depth--;
                continue;
            }
            long value = level.candidates.next();
            if (!level.accepts(value)) continue;
            row[depth] = value;
            if (depth == filterDepth && !filter.test(row)) continue;
            if (depth == split) {
                long n = 1;
                long choices = 0;
                for (int i = depth + 1; i < width && n != 0; i++) {
                    if (!levels[i].repeated) {
                        choices = levels[i].count(row, check);
                    }
                    n = Math.multiplyExact(n, choices);
                }
                count = Math.addExact(count, n);
                continue;
            }
            if (depth + 1 < levels.length) {
                if (levels[depth + 1].open(row)) depth++;
                continue;
            }
            if (sink != null) sink.accept(row);
            count = Math.incrementExact(count);
            depth = width - 1;
        }
        return count;
    }
}
