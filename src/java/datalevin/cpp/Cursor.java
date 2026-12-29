package datalevin.cpp;

import static datalevin.cpp.UnsafeAccess.UNSAFE;

import org.bytedeco.javacpp.*;
import datalevin.dtlvnative.DTLV;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Wrap a MDB_cursor
 */
public class Cursor {

    private static final int MDB_VAL_STRUCT_SIZE
        = Pointer.sizeof(DTLV.MDB_val.class);
    private static final int MDB_VAL_SIZE_OFFSET
        = Pointer.offsetof(DTLV.MDB_val.class, "mv_size");
    private static final int MDB_VAL_DATA_OFFSET
        = Pointer.offsetof(DTLV.MDB_val.class, "mv_data");

    private DTLV.MDB_cursor ptr;

    private BufVal key;
    private BufVal val;
    private BufVal[] iteratorBuffers;
    private ByteBuffer iteratorId;
    private DTLV.MDB_val multipleVals;
    private boolean ownsMultipleVals;
    Txn.ReadCursorPool pool;
    boolean pooled;

    public Cursor(DTLV.MDB_cursor ptr, BufVal key, BufVal val) {
        this(ptr, key, val, null, true);
    }

    private Cursor(DTLV.MDB_cursor ptr, BufVal key, BufVal val,
                   DTLV.MDB_val multipleVals, boolean ownsMultipleVals) {
        this.ptr = ptr;
        this.key = key;
        this.val = val;
        this.multipleVals = multipleVals;
        this.ownsMultipleVals = ownsMultipleVals;
    }

    /**
     * Factory method to create an instance
     */
    public static Cursor create(Txn txn, Dbi dbi, BufVal key, BufVal val) {

        DTLV.MDB_cursor ptr = new DTLV.MDB_cursor();

        Util.checkRc(DTLV.mdb_cursor_open(txn.get(), dbi.get(), ptr));

        // A writable metadata cursor can mutate rows without Dbi.put/del.
        // Conservatively invalidate on open, including cursors only used to read.
        dbi.noteWrite(txn);

        return new Cursor(ptr, key, val);
    }

    /**
     * Create a cursor that borrows reusable MDB_MULTIPLE descriptors.
     */
    public static Cursor create(Txn txn, Dbi dbi, BufVal key, BufVal val,
                                DTLV.MDB_val multipleVals) {

        if (multipleVals == null) {
            throw new IllegalArgumentException(
                "Reusable multiple values cannot be null");
        }

        DTLV.MDB_cursor ptr = new DTLV.MDB_cursor();

        Util.checkRc(DTLV.mdb_cursor_open(txn.get(), dbi.get(), ptr));
        dbi.noteWrite(txn);

        return new Cursor(ptr, key, val, multipleVals, false);
    }

    /**
     * Return the MDB_cursor pointer to be used in DTLV calls
     */
    public DTLV.MDB_cursor ptr() {
        return ptr;
    }

    /**
     * Position cursor
     */
    public boolean seek(int op) {
        int rc = DTLV.mdb_cursor_get(ptr(), key.ptr(), val.ptr(), op);
        Util.checkRc(rc);
        if (rc == DTLV.MDB_NOTFOUND) {
            return false;
        } else {
            return true;
        }
    }

    public boolean get(BufVal k, int op) {

        key.in(k);

        int rc = DTLV.mdb_cursor_get(ptr(), key.ptr(), val.ptr(), op);
        Util.checkRc(rc);
        if (rc == DTLV.MDB_NOTFOUND) {
            return false;
        } else {
            return true;
        }
    }

    public boolean get(BufVal k, BufVal v, int op) {

        key.in(k);
        val.in(v);

        int rc = DTLV.mdb_cursor_get(ptr(), key.ptr(), val.ptr(), op);
        Util.checkRc(rc);
        if (rc == DTLV.MDB_NOTFOUND) {
            return false;
        } else {
            return true;
        }
    }

    public BufVal key() {
        return key;
    }

    public BufVal val() {
        return val;
    }

    // A nested lookup reuses the transaction's scratch buffers. Keep the
    // pointers retained by a native iterator on its borrowed cursor.
    private BufVal iteratorBuffer(int slot, int capacity) {
        if (iteratorBuffers == null) iteratorBuffers = new BufVal[6];
        if (iteratorBuffers[slot] == null) {
            iteratorBuffers[slot] = new BufVal(capacity);
        }
        return iteratorBuffers[slot];
    }

    /** The two key bounds followed by the two duplicate value bounds. */
    public BufVal rangeBound(int slot, int capacity) {
        return iteratorBuffer(slot, capacity);
    }

    /** Output descriptors stay valid until this iterator advances. */
    public BufVal iteratorKey() {
        return iteratorBuffer(4, 0);
    }

    public BufVal iteratorVal() {
        return iteratorBuffer(5, 0);
    }

    /** Scratch for the one-ID view of a packed AVE page. */
    ByteBuffer iteratorId() {
        if (iteratorId == null) {
            iteratorId = ByteBuffer.allocateDirect(Long.BYTES);
        }
        return iteratorId.order(ByteOrder.BIG_ENDIAN);
    }

    /**
     * Store the key/value currently held by this cursor's buffers.
     */
    public void put(int flags) {
        Util.checkRc(DTLV.mdb_cursor_put(ptr(), key.ptr(), val.ptr(), flags));
    }

    /**
     * Store the current key/value unless the key already exists.
     *
     * MDB_NOOVERWRITE replaces the supplied data MDB_val with the existing
     * value on MDB_KEYEXIST. Restore our reusable value buffer before
     * returning so it never retains an LMDB-owned pointer.
     */
    public boolean tryPut(int flags) {
        int rc = DTLV.mdb_cursor_put(ptr(), key.ptr(), val.ptr(), flags);
        if (rc == DTLV.MDB_KEYEXIST) {
            val.reset();
            return false;
        }
        Util.checkRc(rc);
        return true;
    }

    /**
     * Store contiguous fixed-size duplicate values with MDB_MULTIPLE.
     *
     * The values buffer must contain {@code itemCount} adjacent items of
     * {@code itemSize} bytes. The buffer belongs to the caller and remains
     * valid for the duration of this call.
     */
    public long putMultiple(BufVal values, long itemSize, long itemCount,
                            int flags) {
        if (values == null) {
            throw new IllegalArgumentException("Values buffer cannot be null");
        }
        if (itemSize <= 0 || itemCount <= 0) {
            throw new IllegalArgumentException(
                "Item size and count must both be positive");
        }

        final long required;
        try {
            required = Math.multiplyExact(itemSize, itemCount);
        } catch (ArithmeticException e) {
            throw new IllegalArgumentException("Multiple value buffer is too large", e);
        }
        if (values.size() < required) {
            throw new IllegalArgumentException(
                "Values buffer is smaller than itemSize * itemCount");
        }

        if (multipleVals == null) {
            multipleVals = new DTLV.MDB_val(2);
        }

        multipleVals.position(0);
        final boolean useUnsafe = UnsafeAccess.isAvailable();
        final long secondValAddress = useUnsafe
            ? multipleVals.address() + MDB_VAL_STRUCT_SIZE
            : 0L;
        if (useUnsafe) {
            final long firstValAddress = multipleVals.address();
            /* JavaCPP Pointer.address() is the allocation base, independent
             * of logical position. Advance by the native struct size so the
             * count lands in the second MDB_val rather than overwriting the
             * first one's size. */
            UNSAFE.putLong(firstValAddress + MDB_VAL_SIZE_OFFSET, itemSize);
            UNSAFE.putLong(firstValAddress + MDB_VAL_DATA_OFFSET,
                           values.inAddr());
            UNSAFE.putLong(secondValAddress + MDB_VAL_SIZE_OFFSET, itemCount);
        } else {
            multipleVals.mv_size(itemSize).mv_data(values.data());
            multipleVals.position(1).mv_size(itemCount);
            multipleVals.position(0);
        }

        final int rc = DTLV.mdb_cursor_put(
            ptr(), key.ptr(), multipleVals, flags | DTLV.MDB_MULTIPLE);
        final long processed;
        if (useUnsafe) {
            processed = UNSAFE.getLong(secondValAddress + MDB_VAL_SIZE_OFFSET);
        } else {
            processed = multipleVals.position(1).mv_size();
            multipleVals.position(0);
        }
        Util.checkRc(rc);
        return processed;
    }

    /**
     * Close and free memory
     */
    public void close() {
        if (ptr == null) return;
        if (pool != null) {
            pool.remove(this);
            pool = null;
        }
        DTLV.mdb_cursor_close(ptr);
        ptr.close();
        ptr = null;
        if (iteratorBuffers != null) {
            for (BufVal buffer : iteratorBuffers) {
                if (buffer != null) buffer.close();
            }
            iteratorBuffers = null;
        }
        if (multipleVals != null) {
            if (ownsMultipleVals) {
                multipleVals.position(0).close();
            }
            multipleVals = null;
        }
    }

    /** Return a borrowed cursor to its transaction, or close an unpooled one. */
    public void release() {
        if (ptr == null) return;
        if (pool == null) close();
        else pool.release(this);
    }

    /**
     * Count duplicates for packed, fixed-width keys on a read-only cursor.
     * DLMDB visits each distinct hit once, in database order. Scatter back
     * to input order, leaving zeroes for missing keys.
     */
    public long[] countBatch(ByteBuffer packed, int width) {
        if (!packed.isDirect() || width <= 0
            || packed.remaining() % width != 0) {
            throw new IllegalArgumentException("Invalid packed keys");
        }
        int n = packed.remaining() / width;
        long[] counts = new long[n];
        if (n == 0) return counts;

        try (BytePointer data = new BytePointer(packed.slice());
             DTLV.MDB_val keys = new DTLV.MDB_val(n);
             SizeTPointer copies = new SizeTPointer(1);
             SizeTPointer degree = new SizeTPointer(1)) {
            ByteBuffer vals =
                keys.asByteBuffer().order(ByteOrder.nativeOrder());
            long address = data.address();
            for (int i = 0; i < n; i++, address += width) {
                int offset = i * MDB_VAL_STRUCT_SIZE;
                vals.putLong(offset + MDB_VAL_SIZE_OFFSET, width);
                vals.putLong(offset + MDB_VAL_DATA_OFFSET, address);
            }

            DTLV.MDB_key_batch batch = new DTLV.MDB_key_batch();
            // Borrowed from the batch. Only valid until destroy.
            SizeTPointer indices = new SizeTPointer();
            Util.checkRc(DTLV.mdb_key_batch_create(batch, ptr, keys, n));
            try {
                int rc;
                while ((rc = DTLV.mdb_key_batch_next(
                            batch, null, null, indices, copies))
                       != DTLV.MDB_NOTFOUND) {
                    Util.checkRc(rc);
                    Util.checkRc(DTLV.mdb_cursor_count(ptr, degree));
                    long count = degree.get();
                    long size = copies.get();
                    for (int j = 0; j < size; j++) {
                        counts[(int) indices.get(j)] = count;
                    }
                }
            } finally {
                DTLV.mdb_key_batch_destroy(batch);
            }
        }
        return counts;
    }

    /**
     * Return count of duplicates for current key.
     */
    public long count() {
        SizeTPointer cPtr = new SizeTPointer(1);
        Util.checkRc(DTLV.mdb_cursor_count(ptr, cPtr));
        long res = (long)cPtr.get();
        cPtr.close();
        return res;
    }

    /**
     * Delete the key/data pair to which the cursor refers.
     */
    public void delete(int flags) {
        Util.checkRc(DTLV.mdb_cursor_del(ptr(), flags));
    }

    /**
     * Renew cursor.
     */
    public Cursor renew(Txn txn) {
        if (ptr == null) throw new IllegalStateException("Cursor is closed");
        if (pool != null && pool.txn != txn) {
            throw new IllegalArgumentException(
                "Pooled cursor belongs to a different transaction");
        }
        Util.checkRc(DTLV.mdb_cursor_renew(txn.get(), ptr));
        return this;
    }

    /** Renew a pooled cursor with the caller's buffers for its next use. */
    Cursor renew(Txn txn, BufVal key, BufVal val) {
        renew(txn);
        this.key = key;
        this.val = val;
        return this;
    }
}
