package datalevin;

/**
 * Exception thrown when a Datalevin JSON API request fails.
 */
public final class DatalevinException extends RuntimeException {

    private final String errorType;
    private final Object data;

    DatalevinException(String message, String errorType, Object data) {
        this(message, errorType, data, null);
    }

    DatalevinException(String message, String errorType, Object data, Throwable cause) {
        super(message, cause);
        this.errorType = errorType;
        this.data = data;
    }

    /**
     * Returns the error type reported by the server, when available.
     */
    public String getErrorType() {
        return errorType;
    }

    boolean isReadOnlyTransaction() {
        return ":transaction/read-only".equals(errorType);
    }

    /**
     * Returns structured error data reported by the server, when available.
     */
    public Object getData() {
        return data;
    }
}
