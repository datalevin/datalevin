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

import clojure.lang.Numbers;
import org.eclipse.collections.api.iterator.LongIterator;
import org.eclipse.collections.impl.map.mutable.UnifiedMap;
import org.eclipse.collections.impl.map.mutable.primitive.LongIntHashMap;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

/**
 * One-pass sum/avg/count over an input already proven distinct in the complete
 * find/with projection. Values retain Clojure's boxed numeric-tower arithmetic;
 * group keys use the same equality as ordinary query results.
 */
public final class GroupedAggregate {
    public static final int KEY = 0;
    public static final int SUM = 1;
    public static final int AVG = 2;
    public static final int COUNT = 3;

    public record Result(Iterable<Object[]> rows, int groupCount) {}

    private final int[] columns;
    private final int[] operations;
    private final int[] groupColumns;
    private final Map<Object, Object> groups;
    private final GroupKey lookup;

    public GroupedAggregate(int[] columns, int[] operations) {
        this.columns = columns.clone();
        this.operations = operations.clone();
        int n = 0;
        for (int operation : operations) if (operation == KEY) n++;
        // GroupKey already implements query equality and the tuple hash.
        // Only a bare key needs the map's custom hashing strategy.
        groups = n == 1 ? new QueryKey.KeyMap() : new UnifiedMap<>();
        groupColumns = new int[n];
        for (int i = 0, j = 0; i < operations.length; i++) {
            if (operations[i] == KEY) groupColumns[j++] = columns[i];
        }
        lookup = new GroupKey(new Object[n]);
    }

    public Result addRows(List<Object[]> tuples, Runnable checkpoint) {
        return addRows(tuples, 0, checkpoint);
    }

    private Result addRows(List<Object[]> tuples, int start, Runnable checkpoint) {
        for (int i = start, n = tuples.size(); i < n; i++) {
            if ((i & 4095) == 0) checkpoint.run();
            add(tuples.get(i));
        }
        return new Result(results(), groupCount());
    }

    /**
     * Count already-distinct rows by one key. If a different key type occurs,
     * seed the ordinary key map with the counts so far and consume the suffix.
     */
    public static Result countLongKeys(List<Object[]> tuples, int keyColumn,
                                       boolean keyFirst, Runnable checkpoint) {
        LongIntHashMap counts = new LongIntHashMap();
        for (int i = 0, n = tuples.size(); i < n; i++) {
            if ((i & 4095) == 0) checkpoint.run();
            Object[] tuple = tuples.get(i);
            if (tuple[keyColumn] instanceof Long key) {
                counts.addToValue(key.longValue(), 1);
            } else {
                int keyOutput = keyFirst ? 0 : 1;
                GroupedAggregate fallback = new GroupedAggregate(
                        new int[]{keyColumn, keyColumn},
                        keyFirst ? new int[]{KEY, COUNT} : new int[]{COUNT, KEY});
                LongIterator keys = counts.keySet().longIterator();
                for (int groupIndex = 0; keys.hasNext(); groupIndex++) {
                    if ((groupIndex & 4095) == 0) checkpoint.run();
                    long key = keys.next();
                    Group group = new Group(2);
                    group.values[keyOutput] = key;
                    group.count = counts.get(key);
                    fallback.groups.put(key, group);
                }
                fallback.add(tuple);
                return fallback.addRows(tuples, i + 1, checkpoint);
            }
        }
        return new Result(() -> new Iterator<>() {
            private final LongIterator keys = counts.keySet().longIterator();

            @Override public boolean hasNext() { return keys.hasNext(); }

            @Override public Object[] next() {
                long key = keys.next();
                int count = counts.get(key);
                return keyFirst ? new Object[]{key, count} : new Object[]{count, key};
            }
        }, counts.size());
    }

    /** Consume a borrowed engine tuple, retaining only per-group state. */
    public void add(Object[] tuple) {
        consume(tuple, false);
    }

    /** Count a qualifying row whose sums are updated by the compiled code. */
    public Group beginRow(Object[] tuple) {
        return consume(tuple, true);
    }

    // Keep the ordinary per-column loop inline. The compiled path shares
    // key lookup and counting, then supplies each update from a JVM local.
    private Group consume(Object[] tuple, boolean direct) {
        Object key;
        if (groupColumns.length == 1) {
            key = tuple[groupColumns[0]];
        } else {
            for (int i = 0; i < groupColumns.length; i++) {
                lookup.values[i] = tuple[groupColumns[i]];
            }
            lookup.hash = ArrayUtil.hashObjectArray(lookup.values);
            key = lookup;
        }
        Group group = (Group) groups.get(key);
        if (group == null) {
            group = new Group(operations.length);
            for (int i = 0; i < operations.length; i++) {
                group.values[i] = operations[i] == KEY ? tuple[columns[i]] : 0L;
            }
            groups.put(key == lookup ? new GroupKey(lookup.values.clone())
                                     : key, group);
        }
        group.count++;
        if (direct) return group;
        for (int i = 0; i < operations.length; i++) {
            if (operations[i] == SUM || operations[i] == AVG) {
                Object value = tuple[columns[i]];
                if (group.doubles != null && group.doubles[i]
                        && value instanceof Double number) {
                    // Exactly the same left-to-right DoubleOps addition, with
                    // boxing deferred until output or a numeric-tower change.
                    group.sums[i] += number.doubleValue();
                } else {
                    Object sum = Numbers.add(group.value(i), value);
                    // Small groups keep the compact boxed state. Allocate
                    // primitive storage only when a group repeatedly adds.
                    if (sum instanceof Double number && group.count >= 32) {
                        if (group.doubles == null) {
                            group.doubles = new boolean[operations.length];
                            group.sums = new double[operations.length];
                        }
                        group.doubles[i] = true;
                        group.sums[i] = number.doubleValue();
                    } else {
                        if (group.doubles != null) group.doubles[i] = false;
                        group.values[i] = sum;
                    }
                }
            }
        }
        return group;
    }

    /** Number of groups retained, without materializing the final rows. */
    public int groupCount() { return groups.size(); }

    /** Count accepted inputs once after merging bounded scan groups. */
    public long inputCount() {
        long total = 0;
        for (Object state : groups.values()) {
            total = Math.addExact(total, ((Group) state).count);
        }
        return total;
    }

    /** Combine disjoint input partitions before finalizing averages. */
    public void merge(GroupedAggregate other) {
        if (other == this || !Arrays.equals(columns, other.columns)
                || !Arrays.equals(operations, other.operations)) {
            throw new IllegalArgumentException("Incompatible aggregate states");
        }
        for (Map.Entry<Object, Object> entry : other.groups.entrySet()) {
            Group source = (Group) entry.getValue();
            Group target = (Group) groups.get(entry.getKey());
            if (target == null) {
                target = new Group(operations.length);
                System.arraycopy(source.values, 0, target.values, 0, operations.length);
                groups.put(entry.getKey(), target);
            }
            for (int i = 0; i < operations.length; i++) {
                if (operations[i] == SUM || operations[i] == AVG) {
                    Object a = target.count == 0 ? 0L : target.value(i);
                    target.values[i] = Numbers.add(a, source.value(i));
                    if (target.doubles != null) target.doubles[i] = false;
                }
            }
            target.count = Math.addExact(target.count, source.count);
        }
    }

    /** Iterate final rows after consumption, preserving built-in average rounding. */
    public Iterable<Object[]> results() {
        return () -> new Iterator<>() {
            private final Iterator<Object> iterator = groups.values().iterator();

            @Override public boolean hasNext() { return iterator.hasNext(); }

            @Override public Object[] next() {
                Group group = (Group) iterator.next();
                Object[] row = group.values.clone();
                for (int i = 0; i < operations.length; i++) {
                    row[i] = group.value(i);
                    if (operations[i] == COUNT) row[i] = group.cardinality();
                    else if (operations[i] == AVG) {
                        row[i] = ((Number) Numbers.divide(row[i],
                                group.cardinality())).doubleValue();
                    }
                }
                return row;
            }
        };
    }

    /** A worker-local group. Compiled programs use output positions. */
    public static final class Group {
        private final Object[] values;
        private double[] sums;
        private boolean[] doubles;
        private long count;
        private Group(int width) {
            values = new Object[width];
        }

        /** Count another row after a compiled lookup resolved this group. */
        public void countRow() { count++; }

        /** The initial group lookup already counted the first match. */
        public void countMatches(long matches) {
            count = Math.addExact(count, matches - 1);
        }

        // A streaming join can exceed the size of a JVM collection.
        private Object cardinality() {
            if (count <= Integer.MAX_VALUE) return Integer.valueOf((int) count);
            return Long.valueOf(count);
        }

        // Keep a checked total in the existing value slot. No extra
        // per-group state is needed for other aggregate types.
        private static final class LongSum {
            long sum;
            LongSum(long first) { sum = first; }
        }

        /** Apply one compiled update, retaining mixed numeric semantics. */
        public void addValue(int i, Object input) {
            if (input instanceof Double number) {
                addDouble(i, number.doubleValue());
                return;
            }
            if ((input instanceof Long || input instanceof Integer)
                    && (doubles == null || !doubles[i])) {
                long n = ((Number) input).longValue();
                if (values[i] instanceof LongSum total) {
                    total.sum = Numbers.add(total.sum, n);
                    return;
                }
                if (count == 1) {
                    values[i] = new LongSum(n);
                    return;
                }
            }
            values[i] = Numbers.add(value(i), input);
            if (doubles != null) doubles[i] = false;
        }

        /** Compiled plans with verified double inputs. */
        public void addDouble(int i, double input) {
            if (doubles == null) {
                doubles = new boolean[values.length];
                sums = new double[values.length];
            }
            if (doubles[i]) {
                sums[i] += input;
            } else {
                sums[i] = Numbers.add(value(i), input);
                doubles[i] = true;
            }
        }

        private Object value(int i) {
            if (doubles != null && doubles[i]) return Double.valueOf(sums[i]);
            if (values[i] instanceof LongSum total) return total.sum;
            return values[i];
        }
    }

    private static final class GroupKey {
        private final Object[] values;
        private int hash;
        private GroupKey(Object[] values) {
            this.values = values;
            hash = ArrayUtil.hashObjectArray(values);
        }
        @Override public int hashCode() { return hash; }
        @Override public boolean equals(Object other) {
            return other instanceof GroupKey key && QueryKey.arrayEquals(values, key.values);
        }
    }
}
