package datalevin;

import org.graalvm.nativeimage.IsolateThread;
import org.graalvm.nativeimage.UnmanagedMemory;
import org.graalvm.nativeimage.c.function.CEntryPoint;
import org.graalvm.nativeimage.c.type.CCharPointer;
import org.graalvm.nativeimage.c.type.CCharPointerPointer;
import org.graalvm.nativeimage.c.type.CTypeConversion;

/** Private bridge to the Rust facade. Only built into the shared image. */
public final class EmbeddedEntry {
    private EmbeddedEntry() {}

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
