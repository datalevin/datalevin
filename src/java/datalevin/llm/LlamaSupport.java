package datalevin.llm;

import java.util.Objects;

/** Shared validation and buffer sizing for the native llama.cpp calls. */
final class LlamaSupport {
    private LlamaSupport() {
    }

    static String modelPath(String path) {
        Objects.requireNonNull(path, "modelPath");
        if (path.isBlank()) {
            throw new IllegalArgumentException("modelPath must not be blank");
        }
        return path;
    }

    static void checkRc(int rc, String action) {
        if (rc != 0) {
            throw failure(action, rc);
        }
    }

    static int tokenCount(int count) {
        if (count < 0) {
            throw failure("count tokens", count);
        }
        return count;
    }

    /** Native size hints may be positive or negative. */
    static int nextBufferSize(int capacity, int rc, String action) {
        int required = Math.abs(rc);
        if (required <= capacity) {
            throw failure(action + " text", rc);
        }
        return (int) Math.min(Integer.MAX_VALUE,
                              Math.max(required, 2L * capacity));
    }

    private static IllegalStateException failure(String action, int rc) {
        return new IllegalStateException(
                "Failed to " + action + " (rc=" + rc + ")");
    }
}
