/* Copyright (c) Huahai Yang. All rights reserved.
 * Distributed under the Eclipse Public License 2.0. */
package datalevin.utl;

import clojure.lang.Util;
import java.util.AbstractCollection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashSet;
import java.util.List;

/** A range-local sink retaining a witness tuple for each unary MIN column. */
public final class MinimumTuples extends AbstractCollection<Object[]> {
    private final int[] columns;
    private final Object[][] winners;
    private long inputCount;

    /** The column layout is shared read-only by the partitions of a single plan. */
    public MinimumTuples(int[] columns) {
        this.columns = columns;
        winners = new Object[columns.length][];
    }

    @Override
    public boolean add(Object[] tuple) {
        if (inputCount++ == 0) {
            Arrays.fill(winners, tuple);
        } else {
            for (int i = 0; i < columns.length; i++) {
                int column = columns[i];
                if (Util.compare(tuple[column], winners[i][column]) < 0) {
                    winners[i] = tuple;
                }
            }
        }
        return true;
    }

    public long inputCount() {
        return inputCount;
    }

    public List<Object[]> rows() {
        if (inputCount == 0) return Collections.emptyList();
        if (winners.length == 1) return Collections.singletonList(winners[0]);
        // The same source row can win several columns. Emit it only once
        // to preserve any uniqueness proof on the original relation.
        return new ArrayList<>(new LinkedHashSet<>(Arrays.asList(winners)));
    }

    @Override
    public int size() {
        return rows().size();
    }

    @Override
    public Iterator<Object[]> iterator() {
        return rows().iterator();
    }
}
