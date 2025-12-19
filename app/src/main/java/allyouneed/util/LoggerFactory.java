package allyouneed.util;

import java.time.Instant;

/**
 * Minimal logger that prints to stdout with class name and timestamp.
 */
public class LoggerFactory {
    public static Logger getLogger(Class<?> clazz) {
        return new Logger(clazz.getSimpleName());
    }

    public static class Logger {
        private final String name;

        public Logger(String name) {
            this.name = name;
        }

        public void info(String message, Object... args) {
            log("INFO", message, args);
        }

        public void warn(String message, Object... args) {
            log("WARN", message, args);
        }

        public void error(String message, Object... args) {
            log("ERROR", message, args);
        }

        private void log(String level, String message, Object... args) {
            String rendered = args == null || args.length == 0 ? message : String.format(message, args);
            System.out.printf("[%s][%s][%s] %s%n", level, name, Instant.now(), rendered);
        }
    }
}
