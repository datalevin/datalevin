package datalevin.cpp;

import datalevin.dtlvnative.DTLV;
import java.lang.invoke.MethodHandle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/** Iterate packed AVE IDs while the caller holds a read-only cursor. */
public final class AveBatch implements AutoCloseable {
    private static final MethodHandle NEXT = Util.find("dtlv_ave_batch_next",
        int.class, DTLV.dtlv_key_iter.class, DTLV.MDB_val.class);

    /** A range needs key advance and page lookup in one native call. */
    public static boolean rangeAvailable() {
        return NEXT != null;
    }

    private DTLV.dtlv_key_iter keys;
    private Cursor cursor;
    private final BufVal key;
    private final BufVal values;
    private final ByteBuffer id;
    private ByteBuffer page;
    private ByteBuffer scalar;
    private long legacyRemaining;
    private boolean exhausted;

    /** Only range iterators can advance before the first seek. */
    public AveBatch(Cursor cursor, DTLV.dtlv_key_iter keys, boolean range) {
        this.cursor = cursor;
        this.keys = keys;
        exhausted = !range;
        try {
            key = cursor.iteratorKey();
            values = cursor.iteratorVal();
            id = cursor.iteratorId();
        } catch (Throwable e) {
            close();
            throw e;
        }
    }

    /** Start a new posting even when the previous one was only partly read. */
    public boolean seek(BufVal target) {
        if (cursor == null) throw new IllegalStateException("Closed AVE batch");
        exhausted = false;
        page = null;
        return load(target);
    }

    /** Advance within the posting or to the next key in a range scan. */
    public boolean advance() {
        if (page != null && page.hasRemaining()) return take();
        return !exhausted && load(null);
    }

    private boolean take() {
        // A raw visitor may have changed the borrowed buffer's byte order.
        id.clear().order(ByteOrder.BIG_ENDIAN);
        id.putLong(0, page.getLong());
        return true;
    }

    /** Borrow one value until the next advance. */
    public ByteBuffer value() {
        ByteBuffer value = scalar == null ? id : scalar;
        return value.clear().order(ByteOrder.BIG_ENDIAN);
    }

    private int nextPage(BufVal target) {
        if (NEXT == null) return legacyPosting(target);
        DTLV.MDB_val input = target == null ? null : target.ptr();
        try {
            return (int) NEXT.invokeExact(keys, input);
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("Native AVE batch failed", e);
        }
    }

    private boolean load(BufVal target) {
        int rc = nextPage(target);
        if (rc == DTLV.DTLV_FALSE) {
            exhausted = true;
            return false;
        }
        // A value-size hint does not guarantee eight-byte duplicates.
        if (rc == DTLV.MDB_SUCCESS) {
            scalar = values.outBuf();
            page = null;
            return true;
        }
        if (rc != DTLV.DTLV_TRUE) {
            Util.checkRc(rc);
            throw new IllegalStateException("Unexpected AVE result " + rc);
        }
        scalar = null;
        page = values.outBuf().order(ByteOrder.BIG_ENDIAN);
        if (!page.hasRemaining() || page.remaining() % Long.BYTES != 0) {
            throw new IllegalStateException("Invalid AVE page size");
        }
        return take();
    }

    // The 1.2.8 count call seeks and supplies the first ID. A singleton
    // needs no other cursor calls. Longer postings use packed pages.
    private int legacyPosting(BufVal target) {
        int op = DTLV.MDB_NEXT_MULTIPLE;
        if (target != null) {
            key.in(target);
            legacyRemaining = DTLV.dtlv_list_val_count(
                cursor.ptr(), key.ptr(), values.ptr());
            if (legacyRemaining == 0) return DTLV.DTLV_FALSE;
            if (legacyRemaining < 0) return (int) legacyRemaining;
            if (values.size() != Long.BYTES) return legacyScalar();
            if (legacyRemaining == 1) {
                exhausted = true;
                return DTLV.DTLV_TRUE;
            }
            op = DTLV.MDB_GET_MULTIPLE;
        } else if (scalar != null) {
            int rc = DTLV.mdb_cursor_get(cursor.ptr(), key.ptr(), values.ptr(),
                                         DTLV.MDB_NEXT_DUP);
            return rc == DTLV.MDB_SUCCESS ? legacyScalar() : rc;
        }
        int rc = DTLV.mdb_cursor_get(cursor.ptr(), key.ptr(), values.ptr(), op);
        if (rc != DTLV.MDB_SUCCESS) return rc;
        legacyRemaining -= values.size() / Long.BYTES;
        if (legacyRemaining < 0) return DTLV.MDB_BAD_VALSIZE;
        exhausted = legacyRemaining == 0;
        return DTLV.DTLV_TRUE;
    }

    private int legacyScalar() {
        exhausted = --legacyRemaining == 0;
        return DTLV.MDB_SUCCESS;
    }

    @Override
    public void close() {
        cursor = null;
        page = null;
        scalar = null;
        exhausted = true;
        if (keys != null) {
            DTLV.dtlv_key_iter_destroy(keys);
            keys = null;
        }
    }
}
