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
import datalevin.cpp.ColumnInput.Batch;
import datalevin.utl.QueryKey.KeyAccumulator;
import java.util.function.Consumer;
import org.eclipse.collections.impl.list.mutable.FastList;

/** Terminal consumers of block-local, ordered selections. */
public final class ColumnScan {
    private ColumnScan() {}

    /**
     * Map logical outputs once per partition. A null projection collects
     * entity IDs directly, without a one-element tuple for every match.
     */
    public static FastList<Object> project(ColumnInput part, int[] sources,
            ColumnFilter[] filters, int[] projection, IFn check) {
        int[] slots = null;
        if (projection != null) {
            slots = new int[projection.length];
            for (int i = 0; i < slots.length; i++)
                slots[i] = sources[projection[i]];
        }
        FastList<Object> out = new FastList<>();
        ColumnFilter.Selection selection =
            new ColumnFilter.Selection(part, sources, filters);
        for (int b = 0; b < part.blockCount(); b++) {
            check.invoke();
            ColumnInput.Block block = part.block(b);
            int n = selection.select(block);
            for (int i = 0; i < n; i++) {
                int offset = selection.rows[i];
                if (slots == null) {
                    out.add(block.longValue(sources[0], offset));
                } else {
                    Object[] row = new Object[slots.length];
                    for (int j = 0; j < slots.length; j++)
                        row[j] = block.value(slots[j], offset);
                    out.add(row);
                }
            }
        }
        check.invoke();
        return out;
    }

    /** The consumer borrows the offsets until it returns. */
    public static void batches(ColumnInput part, int[] sources,
            ColumnFilter[] filters, Consumer<Batch> sink, IFn check) {
        var selection = new ColumnFilter.Selection(part, sources, filters);
        for (int b = 0; b < part.blockCount(); b++) {
            check.invoke();
            Batch batch = selection.batch(part.block(b));
            if (batch != null) sink.accept(batch);
        }
        check.invoke();
    }

    /** Project one reference directly into a semijoin's membership set. */
    public static void addKeys(ColumnInput part, int[] sources,
            ColumnFilter[] filters, int key, KeyAccumulator keys, IFn check) {
        int slot = sources[key];
        batches(part, sources, filters, batch -> {
            var block = batch.block();
            for (int i = 0; i < batch.size(); i++)
                keys.addLong(block.longValue(slot, batch.rows()[i]));
        }, check);
    }
}
