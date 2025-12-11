package allyouneed.util;

import java.util.concurrent.Callable;

public class RetryPolicy {
    private final int maxAttempts;
    private final long initialBackoffMs;

    public RetryPolicy() {
        this(3, 100);
    }

    public RetryPolicy(int maxAttempts, long initialBackoffMs) {
        this.maxAttempts = maxAttempts;
        this.initialBackoffMs = initialBackoffMs;
    }

    public <T> T execute(Callable<T> action) {
        long backoff = initialBackoffMs;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return action.call();
            } catch (Exception e) {
                if (attempt == maxAttempts) {
                    throw new RuntimeException(e);
                }
                try {
                    Thread.sleep(backoff);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
                backoff *= 2;
            }
        }
        throw new IllegalStateException("unreachable");
    }
}
