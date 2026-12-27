// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

/**
 * @param mode                  batch or streaming
 * @param monitorInterval       streaming: how often a watched directory is scanned for new files, such as {@code 10 s}
 * @param rolloverInterval      streaming: how long a part file stays open at most, such as {@code 1 min}. A file
 *                              becomes visible when it is closed and a checkpoint has completed
 * @param kafkaDelivery         the guarantee of Kafka Producer Output. Kettle has no such setting, so it is a run
 *                              option
 * @param transactionalIdPrefix exactly-once only: the start of the Kafka transactional IDs. The sink name is added.
 *                              It must stay the same when a job restarts, and differ between jobs that run at the same
 *                              time
 * @param flinkFunctions        Flink: write number text with the ktra-flink-functions function, which is DecimalFormat,
 *                              so every value and pattern is written exactly as Kettle writes it. Without it, common
 *                              patterns are written out in SQL
 * @param flinkFunctionsJar     Flink: the jar to add to the session (ADD JAR), when it is not in Flink's lib folder;
 *                              null otherwise. Implies {@code flinkFunctions}
 */
public record LowerOptions(Mode mode, String monitorInterval, String rolloverInterval, KafkaDelivery kafkaDelivery,
                           String transactionalIdPrefix, boolean flinkFunctions, String flinkFunctionsJar) {

    /** The delivery guarantee of a Kafka sink. */
    public enum KafkaDelivery {
        AT_LEAST_ONCE, EXACTLY_ONCE;

        /** {@code at-least-once} or {@code exactly-once}. */
        public static KafkaDelivery parse(String text) {
            if (text == null) {
                return AT_LEAST_ONCE;
            }
            return switch (text.trim().toLowerCase(java.util.Locale.ROOT)) {
                case "at-least-once" -> AT_LEAST_ONCE;
                case "exactly-once" -> EXACTLY_ONCE;
                default -> throw new IllegalArgumentException("--kafka-delivery must be at-least-once or exactly-once");
            };
        }
    }

    public LowerOptions {
        mode = mode == null ? Mode.BATCH : mode;
        monitorInterval = monitorInterval == null ? "10 s" : monitorInterval;
        rolloverInterval = rolloverInterval == null ? "1 min" : rolloverInterval;
        kafkaDelivery = kafkaDelivery == null ? KafkaDelivery.AT_LEAST_ONCE : kafkaDelivery;
        for (String d : new String[] {monitorInterval, rolloverInterval}) {
            if (!d.matches("[0-9]+ ?(ms|s|min|h)")) {
                throw new IllegalArgumentException("'" + d + "' is not a duration. Use a number and a unit, such as "
                        + "10 s, 1 min or 2 h");
            }
        }
        flinkFunctions = flinkFunctions || flinkFunctionsJar != null;
        if (flinkFunctionsJar != null && (flinkFunctionsJar.isBlank() || flinkFunctionsJar.contains("'"))) {
            throw new IllegalArgumentException("The Flink functions jar must be a path or URL without quotes");
        }
        if (transactionalIdPrefix != null && !transactionalIdPrefix.matches("[A-Za-z0-9._\\-]{1,100}")) {
            throw new IllegalArgumentException("The Kafka transactional ID prefix may only have letters, digits, "
                    + "'.', '_' and '-'");
        }
    }

    public LowerOptions(Mode mode, String monitorInterval, String rolloverInterval) {
        this(mode, monitorInterval, rolloverInterval, null, null, false, null);
    }

    public LowerOptions(Mode mode, String monitorInterval, String rolloverInterval, KafkaDelivery kafkaDelivery,
                        String transactionalIdPrefix) {
        this(mode, monitorInterval, rolloverInterval, kafkaDelivery, transactionalIdPrefix, false, null);
    }

    public static LowerOptions batch() {
        return new LowerOptions(Mode.BATCH, null, null);
    }

    public static LowerOptions streaming(String monitorInterval, String rolloverInterval) {
        return new LowerOptions(Mode.STREAMING, monitorInterval, rolloverInterval);
    }

    /** These options with another Kafka delivery guarantee and transactional ID prefix. */
    public LowerOptions withKafka(KafkaDelivery delivery, String prefix) {
        return new LowerOptions(mode, monitorInterval, rolloverInterval, delivery, prefix, flinkFunctions,
                flinkFunctionsJar);
    }

    /** These options with the Flink functions on or off, and the jar to add, or null. */
    public LowerOptions withFlinkFunctions(boolean on, String jar) {
        return new LowerOptions(mode, monitorInterval, rolloverInterval, kafkaDelivery, transactionalIdPrefix, on, jar);
    }
}
