package allyouneed.raft.timer;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Handles randomized election timeout scheduling.
 */
public class ElectionTimer {
    private final Duration minTimeout;
    private final Duration maxTimeout;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private ScheduledFuture<?> currentTask;
    private Runnable callback;

    public ElectionTimer(Duration minTimeout, Duration maxTimeout) {
        if (minTimeout.compareTo(maxTimeout) >= 0) {
            throw new IllegalArgumentException("minTimeout must be < maxTimeout");
        }
        this.minTimeout = Objects.requireNonNull(minTimeout, "minTimeout");
        this.maxTimeout = Objects.requireNonNull(maxTimeout, "maxTimeout");
    }

    public synchronized void start(Runnable callback) {
        this.callback = Objects.requireNonNull(callback, "callback");
        scheduleNext();
    }

    public synchronized void reset() {
        if (callback != null) {
            scheduleNext();
        }
    }

    public synchronized void stop() {
        if (currentTask != null) {
            currentTask.cancel(true);
            currentTask = null;
        }
        executor.shutdownNow();
    }

    private void scheduleNext() {
        if (currentTask != null) {
            currentTask.cancel(false);
        }
        long delay = randomDelayMillis();
        currentTask = executor.schedule(() -> {
            Runnable cb;
            synchronized (ElectionTimer.this) {
                cb = callback;
            }
            if (cb != null) {
                cb.run();
            }
        }, delay, TimeUnit.MILLISECONDS);
    }

    private long randomDelayMillis() {
        long min = minTimeout.toMillis();
        long max = maxTimeout.toMillis();
        return ThreadLocalRandom.current().nextLong(min, max);
    }
}
