package allyouneed.raft.timer;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Periodic heartbeat/AppendEntries trigger for leader.
 */
public class HeartbeatScheduler {
    private final Duration interval;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> task;

    public HeartbeatScheduler(Duration interval) {
        this.interval = Objects.requireNonNull(interval, "interval");
    }

    public synchronized void start(Runnable heartbeatTask) {
        stop();
        task = executor.scheduleAtFixedRate(heartbeatTask, 0, interval.toMillis(), TimeUnit.MILLISECONDS);
    }

    public synchronized void stop() {
        if (task != null) {
            task.cancel(true);
            task = null;
        }
    }

    public void shutdown() {
        executor.shutdownNow();
    }
}
