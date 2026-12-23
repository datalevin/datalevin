package datalevin;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

abstract class HandleResource implements AutoCloseable {

    @FunctionalInterface
    interface ResourceCloser {
        void close(Object resource);
    }

    private final ResourceCloser closer;
    private final String jsonHandlePrefix;
    private final String jsonHandleArg;
    private final AtomicReference<Object> resource;
    private final Object jsonSession;
    private final Object jsonLock;
    private String jsonHandle;
    private int inFlightJsonCalls;
    private Thread readThread;
    private HandleResource readParent;
    private HashSet<HandleResource> readChildren;

    HandleResource(Object resource,
                   ResourceCloser closer,
                   String jsonHandlePrefix,
                   String jsonHandleArg) {
        this.resource = new AtomicReference<>(Objects.requireNonNull(resource, "resource"));
        this.closer = Objects.requireNonNull(closer, "closer");
        this.jsonHandlePrefix = Objects.requireNonNull(jsonHandlePrefix, "jsonHandlePrefix");
        this.jsonHandleArg = Objects.requireNonNull(jsonHandleArg, "jsonHandleArg");
        this.jsonSession = ClojureRuntime.jsonApi("new-session-state");
        this.jsonLock = new Object();
    }

    public final Object handle() {
        return requireResource();
    }

    public final boolean isOpen() {
        return resource.get() != null;
    }

    protected final Object resource() {
        return requireResource();
    }

    protected final Object execJson(String op) {
        return execJson(op, Map.of());
    }

    protected final Object execJson(String op, Map<String, ?> args) {
        String handle = beginJsonCall();
        try {
            LinkedHashMap<String, Object> request = new LinkedHashMap<>();
            request.put(jsonHandleArg, handle);
            if (args != null) {
                request.putAll(args);
            }
            return JsonBridge.call(jsonSession, op, request);
        } finally {
            endJsonCall();
        }
    }

    protected final boolean isReleased() {
        return resource.get() == null;
    }

    protected final Object replaceResource(Object next) {
        Objects.requireNonNull(next, "next");
        synchronized (jsonLock) {
            Object current = requireResource();
            awaitJsonCalls();
            if (jsonHandle != null) {
                ClojureRuntime.jsonApi("unregister!", jsonSession, jsonHandle);
                jsonHandle = null;
            }
            resource.set(next);
            return current;
        }
    }

    // Called before handing a borrowed read view to user code.
    final void bindReadThread() {
        readThread = Thread.currentThread();
    }

    final boolean isReadView() {
        return readThread != null;
    }

    // Derived views share the callback's thread and cannot outlive it.
    final void bindReadChild(HandleResource child) {
        if (readThread != null) {
            child.bindReadThread();
            child.readParent = this;
            if (readChildren == null) readChildren = new HashSet<>();
            readChildren.add(child);
        }
    }

    private void checkReadThread() {
        if (readThread != null && readThread != Thread.currentThread()) {
            throw new IllegalStateException(
                    "Read transaction view belongs to another thread.");
        }
    }

    private Object requireResource() {
        checkReadThread();
        Object current = resource.get();
        if (current == null) {
            throw new IllegalStateException(getClass().getSimpleName() + " is closed.");
        }
        return current;
    }

    private String beginJsonCall() {
        synchronized (jsonLock) {
            Object current = requireResource();
            if (jsonHandle == null) {
                jsonHandle = (String) ClojureRuntime.jsonApi("register!",
                                                             jsonSession,
                                                             jsonHandlePrefix,
                                                             ClojureCodec.keyword(jsonHandlePrefix),
                                                             current);
            }
            inFlightJsonCalls++;
            return jsonHandle;
        }
    }

    private void endJsonCall() {
        synchronized (jsonLock) {
            inFlightJsonCalls--;
            if (inFlightJsonCalls == 0) {
                jsonLock.notifyAll();
            }
        }
    }

    private void awaitJsonCalls() {
        boolean interrupted = false;
        while (inFlightJsonCalls > 0) {
            try {
                jsonLock.wait();
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        checkReadThread();
        Object current = resource.getAndSet(null);
        if (current == null) {
            return;
        }
        if (readParent != null) {
            readParent.readChildren.remove(this);
            readParent = null;
        }
        String handleToUnregister;
        synchronized (jsonLock) {
            awaitJsonCalls();
            handleToUnregister = jsonHandle;
            jsonHandle = null;
        }
        try {
            if (readChildren != null) {
                for (HandleResource child : readChildren) {
                    child.readParent = null;
                    child.close();
                }
                readChildren = null;
            }
            if (handleToUnregister != null) {
                ClojureRuntime.jsonApi("unregister!", jsonSession, handleToUnregister);
            }
        } finally {
            try {
                closer.close(current);
            } catch (DatalevinException e) {
                // A read-only rejection happens before native teardown.
                if (e.isReadOnlyTransaction()) {
                    resource.compareAndSet(null, current);
                }
                throw e;
            }
        }
    }
}
