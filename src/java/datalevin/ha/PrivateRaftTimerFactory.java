package datalevin.ha;

import com.alipay.sofa.jraft.Node;
import com.alipay.sofa.jraft.RaftGroupService;
import com.alipay.sofa.jraft.util.SPI;
import com.alipay.sofa.jraft.util.timer.DefaultRaftTimerFactory;
import com.alipay.sofa.jraft.util.timer.DefaultTimer;
import com.alipay.sofa.jraft.util.timer.Timer;

/** Schedules the four node timers at their deadlines during Datalevin authority startup. */
@SPI(name = "datalevin", priority = 1)
public final class PrivateRaftTimerFactory extends DefaultRaftTimerFactory {
    // JRaft selects one factory per JVM but allocates a node's timers synchronously in start().
    private static final ThreadLocal<Boolean> startingAuthority = new ThreadLocal<>();

    public static Node start(RaftGroupService service) {
        if (Boolean.TRUE.equals(startingAuthority.get())) {
            return service.start();
        }
        startingAuthority.set(true);
        try {
            return service.start();
        } finally {
            startingAuthority.remove();
        }
    }

    private static boolean usePrivateTimer(boolean shared) {
        return !shared && Boolean.TRUE.equals(startingAuthority.get());
    }

    @Override
    public Timer getElectionTimer(boolean shared, String name) {
        return usePrivateTimer(shared) ? new DefaultTimer(1, name) : super.getElectionTimer(shared, name);
    }

    @Override
    public Timer getVoteTimer(boolean shared, String name) {
        return usePrivateTimer(shared) ? new DefaultTimer(1, name) : super.getVoteTimer(shared, name);
    }

    @Override
    public Timer getStepDownTimer(boolean shared, String name) {
        return usePrivateTimer(shared) ? new DefaultTimer(1, name) : super.getStepDownTimer(shared, name);
    }

    @Override
    public Timer getSnapshotTimer(boolean shared, String name) {
        return usePrivateTimer(shared) ? new DefaultTimer(1, name) : super.getSnapshotTimer(shared, name);
    }
}
