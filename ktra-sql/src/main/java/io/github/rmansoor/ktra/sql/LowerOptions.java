package io.github.rmansoor.ktra.sql;

/**
 * @param mode             batch or streaming
 * @param monitorInterval  streaming: how often a watched directory is scanned for new files, such as {@code 10 s}
 * @param rolloverInterval streaming: how long a part file stays open at most, such as {@code 1 min}. A file becomes
 *                         visible when it is closed and a checkpoint has completed
 */
public record LowerOptions(Mode mode, String monitorInterval, String rolloverInterval) {

    public LowerOptions {
        mode = mode == null ? Mode.BATCH : mode;
        monitorInterval = monitorInterval == null ? "10 s" : monitorInterval;
        rolloverInterval = rolloverInterval == null ? "1 min" : rolloverInterval;
        for (String d : new String[] {monitorInterval, rolloverInterval}) {
            if (!d.matches("[0-9]+ ?(ms|s|min|h)")) {
                throw new IllegalArgumentException("'" + d + "' is not a duration. Use a number and a unit, such as "
                        + "10 s, 1 min or 2 h");
            }
        }
    }

    public static LowerOptions batch() {
        return new LowerOptions(Mode.BATCH, null, null);
    }

    public static LowerOptions streaming(String monitorInterval, String rolloverInterval) {
        return new LowerOptions(Mode.STREAMING, monitorInterval, rolloverInterval);
    }
}
