package allyouneed.util;

import java.util.function.Supplier;

/**
 * Simple retry policy with exponential backoff.
 */
public class RetryPolicy {
    private final int maxAttempts;
    private final long initialDelayMs;
    private final double backoffMultiplier;

    public RetryPolicy(int maxAttempts, long initialDelayMs, double backoffMultiplier) {
        this.maxAttempts = maxAttempts;
        this.initialDelayMs = initialDelayMs;
        this.backoffMultiplier = backoffMultiplier;
    }

    public static RetryPolicy defaultPolicy() {
        return new RetryPolicy(3, 50, 2.0);
    }

    public <T> T execute(Supplier<T> operation) throws Exception {
        Exception lastException = null;
        long delay = initialDelayMs;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return operation.get();
            } catch (Exception e) {
                lastException = e;
                if (attempt < maxAttempts) {
                    try {
                        Thread.sleep(delay);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        throw e;
                    }
                    delay = (long) (delay * backoffMultiplier);
                }
            }
        }

        throw lastException;
    }

    public void executeVoid(Runnable operation) throws Exception {
        execute(() -> {
            operation.run();
            return null;
        });
    }
}
