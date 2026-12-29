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

import clojure.lang.AFn;
import clojure.lang.IFn;
import clojure.lang.Keyword;
import clojure.lang.RT;
import datalevin.cpp.EavProjection.DoubleCell;
import datalevin.utl.QueryKey;
import java.nio.DoubleBuffer;
import java.nio.LongBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.eclipse.collections.impl.list.mutable.FastList;

/**
 * One ordered prefix of a scalar EAV scan. A single writer copies values
 * before the consumer sees the borrowed row. After sealing, all cursors and
 * scratch cells belong to the readers. No LMDB buffers survive the scan.
 */
public final class EavColumns implements ColumnInput {
    // Positive layout entries give a bounded string dictionary capacity.
    private static final int MAX_CHARS = EavStringCache.MAX_KEY_BYTES;

    private static final class Codes {
        final HashMap<String, Integer> codes = new HashMap<>();
    }

    private final int[] layout;
    private final ArrayList<Object[]> blocks = new ArrayList<>();
    private final String[][] strings;
    private Codes[] writers;
    private final long blockBytes;
    private final AtomicLong remaining;
    private boolean valid = true;
    private boolean full;
    private long count;
    private long size;
    private long first;
    private long last;
    private boolean dense = true;

    /** Reserve before allocating. Charge arrays, references and headers. */
    private boolean reserve(long bytes) {
        long left;
        do {
            left = remaining.get();
            if (left < bytes) return false;
        } while (!remaining.compareAndSet(left, left - bytes));
        return true;
    }

    private static long metadataBytes(int[] layout) {
        long metadata = 1024L + 128L * layout.length;
        for (int kind : layout) {
            // Allow for the string, backing array, reference, map and code.
            if (kind > 0) metadata += 256L * kind;
        }
        return metadata;
    }

    private static long blockBytes(int[] layout) {
        long width = 0;
        for (int kind : layout) {
            // Charge each short immutable object as if it were distinct.
            if (kind == OBJECT) width += 256;
            else width += kind < 0 ? 8 : kind <= 256 ? 1 : 2;
        }
        return ROWS * width + 128L + 64L * layout.length;
    }

    /** Cost of one usable range including dictionary and one block. */
    public static long minimumBytes(int[] layout) {
        return metadataBytes(layout) + blockBytes(layout);
    }

    /** Full dense partition including the last partially occupied block. */
    public static long denseBytes(int[] layout, long rows) {
        long blocks = 1 + (rows - 1) / ROWS;
        return Math.addExact(metadataBytes(layout),
                             Math.multiplyExact(blocks, blockBytes(layout)));
    }

    public EavColumns(int[] layout, AtomicLong remaining) {
        this.layout = layout.clone();
        this.remaining = remaining;
        blockBytes = blockBytes(layout);
        strings = new String[layout.length][];
        writers = new Codes[layout.length];
        if (!reserve(metadataBytes(layout))) {
            valid = false;
            return;
        }
        for (int c = 0; c < layout.length; c++) {
            if (layout[c] > 0) {
                writers[c] = new Codes();
                strings[c] = new String[layout[c]];
            }
        }
    }

    private boolean allocate() {
        if (!reserve(blockBytes)) return false;
        Object[] block = new Object[layout.length];
        for (int c = 0; c < layout.length; c++) {
            int kind = layout[c];
            block[c] = switch (kind) {
                case LONG, INSTANT -> new long[ROWS];
                case DOUBLE -> new double[ROWS];
                case OBJECT -> new Object[ROWS];
                default -> kind <= 256 ? new byte[ROWS] : new short[ROWS];
            };
        }
        blocks.add(block);
        return true;
    }

    private boolean add(Object[] row, int[] columns) {
        if (writers == null) throw new IllegalStateException("Sealed");
        count++;
        if (full) return true;
        int i = (int) (size % ROWS);
        if (i == 0 && !allocate()) {
            full = true;
            return true;
        }
        Object[] block = blocks.get(blocks.size() - 1);
        for (int c = 0; c < layout.length; c++) {
            Object value = row[columns[c]];
            int kind = layout[c];
            if (kind == LONG) {
                if (!(value instanceof Long v)) return false;
                ((long[]) block[c])[i] = v;
            } else if (kind == INSTANT) {
                if (!(value instanceof Date date)) return false;
                ((long[]) block[c])[i] = date.getTime();
            } else if (kind == OBJECT) {
                if (value instanceof Keyword k) {
                    String ns = k.getNamespace();
                    int n = ns == null ? 0 : ns.length();
                    if (n + k.getName().length() > MAX_CHARS) return false;
                } else if (!(value instanceof String s)
                           || s.length() > MAX_CHARS) return false;
                ((Object[]) block[c])[i] = value;
            } else if (kind == DOUBLE) {
                if (value instanceof DoubleCell cell) {
                    ((double[]) block[c])[i] = cell.value;
                } else if (value instanceof Double v) {
                    ((double[]) block[c])[i] = v;
                } else return false;
            } else {
                if (!(value instanceof String s) || s.length() > MAX_CHARS)
                    return false;
                HashMap<String, Integer> codes = writers[c].codes;
                Integer id = codes.get(s);
                if (id == null) {
                    // Filter masks have exactly kind entries. Reject the
                    // build before assigning an out-of-range code.
                    if (codes.size() >= kind) return false;
                    id = codes.size();
                    codes.put(s, id);
                    strings[c][id] = s;
                }
                if (kind <= 256) ((byte[]) block[c])[i] = id.byteValue();
                else ((short[]) block[c])[i] = id.shortValue();
            }
        }
        last = row[0] instanceof EavProjection.EntityCell cell
            ? cell.value : (Long) row[0];
        if (size == 0) first = last;
        else if (last != first + size) dense = false;
        size++;
        return true;
    }

    /** A null consumer requests a build without streaming the rows. */
    public IFn recorder(int[] columns, IFn consume) {
        return new Recorder(columns, consume);
    }

    final class Recorder extends AFn {
        private final int[] columns;
        final IFn consume;

        Recorder(int[] columns, IFn consume) {
            this.columns = columns;
            this.consume = consume;
        }

        @Override public Object invoke(Object tuple) {
            if (valid) valid = add((Object[]) tuple, columns);
            return consume == null ? null : consume.invoke(tuple);
        }

        /** Verify that native and retained columns share the same order. */
        boolean matches(int[] scan, long doubles) {
            if (!valid || columns.length == 0 ||
                columns.length != layout.length) return false;
            int skip = columns[0] == 0 ? 1 : 0;
            if (layout.length != scan.length + skip) return false;
            if (skip == 1 && layout[0] != LONG) return false;
            for (int j = 0; j < scan.length; j++) {
                int kind = (doubles & (1L << j)) == 0 ? LONG : DOUBLE;
                if (columns[skip + j] != scan[j] || layout[skip + j] != kind)
                    return false;
            }
            return true;
        }

        /** Retain a prefix up to the memory limit, counting every row. */
        void append(LongBuffer longs, DoubleBuffer doubles, int stride, int n) {
            if (writers == null) throw new IllegalStateException("Sealed");
            count += n;
            int base = columns[0] == 0 ? 1 : 1 + stride;
            for (int start = 0; start < n && !full;) {
                int offset = (int) (size % ROWS);
                if (offset == 0 && !allocate()) {
                    full = true;
                    break;
                }
                Object[] block = blocks.get(blocks.size() - 1);
                int length = Math.min(n - start, ROWS - offset);
                for (int c = 0; c < layout.length; c++) {
                    int from = base + c * stride + start;
                    if (layout[c] == DOUBLE)
                        doubles.get(from, (double[]) block[c], offset, length);
                    else
                        longs.get(from, (long[]) block[c], offset, length);
                }
                // EAV keys strictly increase. The last retained ID proves
                // density for the whole run, including the previous block.
                if (size == 0) first = longs.get(1);
                start += length;
                size += length;
                last = longs.get(start);
                if (last != first + size - 1) dense = false;
            }
        }
    }

    public boolean seal() {
        writers = null;
        return valid;
    }

    public long count() { return count; }
    public long size() { return size; }
    public long lastId() { return last; }

    /**
     * Prove coverage of the entire sorted batch before invoking predicates.
     * A partial prefix is usable, but no gap may intersect the interval.
     */
    public static boolean covers(EavColumns[] parts, long low, long high) {
        long next = low;
        for (EavColumns part : parts) {
            if (part.size == 0 || part.last < next) continue;
            if (!part.dense || part.first > next) return false;
            if (part.last >= high) return true;
            next = part.last + 1;
        }
        return false;
    }

    private Object value(long id, int c) {
        long pos = id - first;
        Object vector = blocks.get((int) (pos / ROWS))[c];
        int i = (int) (pos % ROWS);
        int kind = layout[c];
        if (kind == DOUBLE) return ((double[]) vector)[i];
        if (kind == LONG) return ((long[]) vector)[i];
        if (kind == INSTANT) return new Date(((long[]) vector)[i]);
        if (kind == OBJECT) return ((Object[]) vector)[i];
        int code = kind <= 256
            ? ((byte[]) vector)[i] & 255 : ((short[]) vector)[i] & 65535;
        return strings[c][code];
    }

    /** Join a covered, sorted batch in input order, retaining duplicates. */
    public static List<Object[]> join(EavColumns[] parts, List<?> tuples,
            int key, int[] sources, Object[] predicates, Object[] equal,
            boolean[] skips, int width, IFn check) {
        FastList<Object[]> out = new FastList<>(tuples.size());
        int range = 0;
        EavColumns part = parts[0];
        rows:
        for (int n = 0; n < tuples.size(); n++) {
            if (n % ROWS == 0) check.invoke();
            Object[] row = (Object[]) tuples.get(n);
            long id = RT.longCast(row[key]);
            while (part.size == 0 || id > part.last) part = parts[++range];
            Object[] joined = width == 0
                ? row : Arrays.copyOf(row, row.length + width, Object[].class);
            int col = row.length;
            for (int j = 0; j < sources.length; j++) {
                if (skips[j] && predicates[j] == null && equal[j] == null)
                    continue;
                Object value = part.value(id, sources[j]);
                if (predicates[j] instanceof IFn test) {
                    Object ok = test.invoke(value);
                    if (ok == null || Boolean.FALSE.equals(ok)) continue rows;
                }
                if (equal[j] instanceof Number index &&
                    !QueryKey.equiv(value, row[index.intValue()]))
                    continue rows;
                if (!skips[j]) joined[col++] = value;
            }
            out.add(joined);
        }
        return out;
    }

    public boolean dense() { return dense; }
    public int blockCount() { return blocks.size(); }
    public int kind(int slot) { return slot == ENTITY ? LONG : layout[slot]; }

    private void requireSealed() {
        if (writers != null || !valid)
            throw new IllegalStateException("Unpublished columns");
    }

    public String dictionaryValue(int slot, int code) {
        requireSealed();
        return strings[slot][code];
    }

    public Block block(int index) {
        requireSealed();
        long start = (long) index * ROWS;
        return new Block(layout, strings, blocks.get(index), dense,
                         first + start,
                         (int) Math.min(ROWS, size - start));
    }

    /** Unfiltered replay of stored slots. Keep selection out of this loop. */
    public void fold(int[] sources, int[] columns, Object[] row,
                     IFn consume, IFn check) {
        requireSealed();
        DoubleCell[] cells = new DoubleCell[sources.length];
        for (int j = 0; j < sources.length; j++) {
            if (row[columns[j]] instanceof DoubleCell cell) cells[j] = cell;
        }
        long left = size;
        for (Object[] block : blocks) {
            check.invoke();
            int n = (int) Math.min(left, ROWS);
            for (int i = 0; i < n; i++) {
                for (int j = 0; j < sources.length; j++) {
                    int c = sources[j];
                    int dest = columns[j];
                    int kind = layout[c];
                    if (kind == OBJECT) {
                        row[dest] = ((Object[]) block[c])[i];
                    } else if (kind == DOUBLE) {
                        double v = ((double[]) block[c])[i];
                        DoubleCell cell = cells[j];
                        if (cell == null) row[dest] = v;
                        else {
                            cell.value = v;
                            row[dest] = cell;
                        }
                    } else if (kind == LONG) {
                        row[dest] = ((long[]) block[c])[i];
                    } else if (kind == INSTANT) {
                        row[dest] = new Date(((long[]) block[c])[i]);
                    } else {
                        int code = kind <= 256
                            ? ((byte[]) block[c])[i] & 255
                            : ((short[]) block[c])[i] & 65535;
                        row[dest] = strings[c][code];
                    }
                }
                consume.invoke(row);
            }
            left -= n;
        }
        check.invoke();
    }
}
