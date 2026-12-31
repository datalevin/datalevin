package datalevin;

import org.graalvm.nativeimage.IsolateThread;
import org.graalvm.nativeimage.UnmanagedMemory;
import org.graalvm.nativeimage.PinnedObject;
import org.graalvm.nativeimage.StackValue;
import org.graalvm.nativeimage.c.function.CFunctionPointer;
import org.graalvm.nativeimage.c.function.InvokeCFunctionPointer;
import org.graalvm.nativeimage.c.function.CEntryPoint;
import org.graalvm.nativeimage.c.type.CCharPointer;
import org.graalvm.nativeimage.c.type.CCharPointerPointer;
import org.graalvm.nativeimage.c.type.CTypeConversion;

/** Private bridge to the Rust facade. Only built into the shared image. */
public final class EmbeddedEntry {
    private EmbeddedEntry() {}

    interface Invoke extends CFunctionPointer {
        @InvokeCFunctionPointer
        int call(long id, CCharPointer input, int size, CCharPointerPointer out);
    }

    interface Free extends CFunctionPointer {
        @InvokeCFunctionPointer
        void call(CCharPointer response, int size);
    }

    private static final class Host
            implements java.util.function.BiFunction<Object, Object, byte[]> {
        private final Invoke invoke;
        private final Free free;

        Host(Invoke invoke, Free free) {
            this.invoke = invoke;
            this.free = free;
        }

        @Override
        public byte[] apply(Object id, Object request) {
            byte[] bytes = (byte[]) request;
            CCharPointerPointer out =
                StackValue.get(CCharPointerPointer.class);
            int len;
            try (PinnedObject pin = PinnedObject.create(bytes)) {
                len = invoke.call(((Number) id).longValue(),
                                  pin.addressOfArrayElement(0),
                                  bytes.length, out);
            }
            if (len <= 0) {
                throw new IllegalStateException("Host UDF unavailable");
            }
            CCharPointer response = out.read();
            try {
                byte[] result = new byte[len];
                CTypeConversion.asByteBuffer(response, len).get(result);
                return result;
            } finally {
                free.call(response, len);
            }
        }
    }

    // Only trusted function pointers from the loading library are installed.
    // Database values carry registry IDs, never addresses.
    @CEntryPoint(name = "dtlv_graal_host_v1")
    public static int install(IsolateThread thread, Invoke invoke, Free free) {
        if (invoke.isNull() || free.isNull()) return -1;
        try {
            Embedded.install(new Host(invoke, free));
            return 0;
        } catch (Throwable failure) {
            return -2;
        }
    }

    /**
     * Copy a borrowed Nippy request into the isolate. On success the caller
     * owns the response, including encoded engine errors. A negative return
     * indicates a bridge failure and leaves the output untouched.
     */
    @CEntryPoint(name = "dtlv_graal_call_v1")
    public static int call(IsolateThread thread, CCharPointer input,
                           int size, CCharPointerPointer output) {
        if (input.isNull() || size <= 0 || output.isNull()) return -1;
        try {
            byte[] request = new byte[size];
            CTypeConversion.asByteBuffer(input, size).get(request);
            byte[] response = Embedded.call(request);
            CCharPointer ptr = UnmanagedMemory.malloc(response.length);
            try {
                CTypeConversion.asByteBuffer(ptr, response.length)
                    .put(response);
                output.write(ptr);
                return response.length;
            } catch (Throwable failure) {
                UnmanagedMemory.free(ptr);
                throw failure;
            }
        } catch (Throwable failure) {
            // No exception may unwind through a C entry point.
            return -2;
        }
    }

    /** Release exactly one response from a successful call. */
    @CEntryPoint(name = "dtlv_graal_release_v1")
    public static void release(IsolateThread thread, CCharPointer ptr) {
        UnmanagedMemory.free(ptr);
    }
}
