package datalevin.cpp;

import org.bytedeco.javacpp.*;
import datalevin.dtlvnative.DTLV;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;

public class Util {

    /** Look up an optional entry point in the loaded dtlvnative release. */
    static MethodHandle find(String name, Class<?> result, Class<?>... args) {
        // Resolve once at class initialization. Keep storage calls enabled.
        if (name.startsWith("dtlv_column_") &&
            Boolean.getBoolean("datalevin.disableNativeColumnKernels"))
            return null;
        try {
            return MethodHandles.publicLookup().findStatic(
                DTLV.class, name, MethodType.methodType(result, args));
        } catch (NoSuchMethodException e) {
            return null;
        } catch (IllegalAccessException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    static RuntimeException nativeFailure(Throwable error, String message) {
        if (error instanceof Error fatal) throw fatal;
        return error instanceof RuntimeException runtime ? runtime
            : new IllegalStateException(message, error);
    }

    public static class DTLVException extends RuntimeException {
        public DTLVException(String msg) {
            super(msg);
        }
    }

    public static class BadReaderLockException extends DTLVException {
        public BadReaderLockException(String msg) {
            super(msg);
        }
    }

    public static class ReaderFullException extends DTLVException {
        public ReaderFullException(String msg) {
            super(msg);
        }
    }

    public static class MapFullException extends DTLVException {
        public MapFullException(String msg) {
            super(msg);
        }
    }

    public static class NotReadyException extends DTLVException {
        public NotReadyException(String msg) {
            super(msg);
        }
    }

    public static class NotResetException extends DTLVException {
        public NotResetException(String msg) {
            super(msg);
        }
    }

    public static class ResetException extends DTLVException {
        public ResetException(String msg) {
            super(msg);
        }
    }

    /**
     * Handle some return codes that we care about
     */
    public static void checkRc(int code) {
        String msg;
        if (code == DTLV.MDB_SUCCESS || code == DTLV.MDB_NOTFOUND) {
            return;
        } else if (code == DTLV.MDB_MAP_FULL) {
            throw new MapFullException("Map full");
        } else {
            BytePointer p = DTLV.mdb_strerror(code);
            msg = p.getString();
            if (code == DTLV.MDB_READERS_FULL) {
                throw new ReaderFullException(msg);
            }
            throw new DTLVException(msg);
        }
    }

    /**
     * Return version of LMDB as a string
     */
    public static String version() {
        String version;
        BytePointer v = DTLV.mdb_version((IntPointer)null,
                                         (IntPointer)null,
                                         (IntPointer)null);
        version = v.getString();
        return version;
    }
}
