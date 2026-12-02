package com.chavaillaz.pipeline;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;

/**
 * Captures the events logged during each test, through an appender added to the root logger of Log4j2, which the
 * tests log to through SLF4J.
 */
public final class LogCapture implements BeforeEachCallback, AfterEachCallback {

    private final List<LogEvent> events = new CopyOnWriteArrayList<>();
    private final Appender appender = new Appender("capture-" + UUID.randomUUID(), events);

    @Override
    public void beforeEach(ExtensionContext context) {
        events.clear();
        LoggerContext logging = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = logging.getConfiguration();
        appender.start();
        configuration.addAppender(appender);
        configuration.getRootLogger().addAppender(appender, null, null);
        logging.updateLoggers();
    }

    @Override
    public void afterEach(ExtensionContext context) {
        LoggerContext logging = (LoggerContext) LogManager.getContext(false);
        Configuration configuration = logging.getConfiguration();
        configuration.getRootLogger().removeAppender(appender.getName());
        logging.updateLoggers();
        appender.stop();
    }

    /**
     * Gives the events logged by a logger.
     *
     * @param logger The name of the logger
     * @return The events, in the order they were logged
     */
    public List<LogEvent> events(String logger) {
        return events.stream()
                .filter(event -> logger.equals(event.getLoggerName()))
                .toList();
    }

    /**
     * Gives the only event logged by a logger.
     *
     * @param logger The name of the logger
     * @return The event
     */
    public LogEvent single(String logger) {
        List<LogEvent> found = events(logger);
        if (found.size() != 1) {
            throw new AssertionError("Expected one event of " + logger + " but found " + found.size() + ": "
                    + found.stream().map(event -> event.getMessage().getFormattedMessage()).toList());
        }
        return found.getFirst();
    }

    /**
     * Gives the message of the only event logged by a logger.
     *
     * @param logger The name of the logger
     * @return The formatted message
     */
    public String message(String logger) {
        return single(logger).getMessage().getFormattedMessage();
    }

    /**
     * Gives the MDC of the only event logged by a logger.
     *
     * @param logger The name of the logger
     * @return The entries of MDC when it was logged
     */
    public Map<String, String> fields(String logger) {
        return single(logger).getContextData().toMap();
    }

    private static final class Appender extends AbstractAppender {

        private final List<LogEvent> events;

        private Appender(String name, List<LogEvent> events) {
            super(name, null, null, true, Property.EMPTY_ARRAY);
            this.events = events;
        }

        @Override
        public void append(LogEvent event) {
            // Copied, as Log4j2 may reuse the instance it hands over for the next event of the thread
            events.add(event.toImmutable());
        }

    }

}
