package allyouneed.util;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Simple logging utility for Raft operations.
 */
public class LoggerFactory {
    private static final DateTimeFormatter TIME_FORMATTER = DateTimeFormatter.ofPattern("HH:mm:ss.SSS");
    private static boolean enabled = true;

    public static Logger getLogger(Class<?> clazz) {
        return new Logger(clazz.getSimpleName());
    }

    public static Logger getLogger(String name) {
        return new Logger(name);
    }

    public static void setEnabled(boolean enabled) {
        LoggerFactory.enabled = enabled;
    }

    public static class Logger {
        private final String name;

        private Logger(String name) {
            this.name = name;
        }

        public void info(String message, Object... args) {
            log("INFO", message, args);
        }

        public void debug(String message, Object... args) {
            log("DEBUG", message, args);
        }

        public void warn(String message, Object... args) {
            log("WARN", message, args);
        }

        public void error(String message, Object... args) {
            log("ERROR", message, args);
        }

        public void error(String message, Throwable t) {
            log("ERROR", message + ": " + t.getMessage());
            if (enabled) {
                t.printStackTrace(System.err);
            }
        }

        private void log(String level, String message, Object... args) {
            if (!enabled) return;
            String time = LocalDateTime.now().format(TIME_FORMATTER);
            String formatted = args.length > 0 ? String.format(message, args) : message;
            System.out.printf("[%s] %-5s [%s] %s%n", time, level, name, formatted);
        }
    }
}
