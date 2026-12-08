package datalevin.utl;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

/** One reusable transfer of record coordinates from the WAL worker to its writer.
 * The writer resets the slot only after draining the preceding batch. Completion
 * (including a failure before framing) wakes the writer through the WAL handoff. */
public final class WalPosition {
    private Thread writer;
    private volatile boolean assigned;
    private volatile boolean waiting;
    private long segment, offset, size, checksum;

    public void start() {
        writer = Thread.currentThread();
        assigned = false;
    }

    public void publish(long segment, long offset, long size, long checksum) {
        this.segment = segment;
        this.offset = offset;
        this.size = size;
        this.checksum = checksum;
        assigned = true;
        if (waiting) LockSupport.unpark(writer);
    }

    public boolean await(AtomicBoolean completed) {
        if (assigned) return true;
        boolean interrupted = false;
        waiting = true;
        try {
            while (!assigned && !completed.get()) {
                if (Thread.interrupted()) interrupted = true;
                LockSupport.park(this);
            }
            return assigned;
        } finally {
            waiting = false;
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    public long segment() { return segment; }
    public long offset() { return offset; }
    public long size() { return size; }
    public long checksum() { return checksum; }
    public void clear() { writer = null; }
}
