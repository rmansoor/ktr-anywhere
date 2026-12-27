// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.sql;

/** Whether the inputs have an end. */
public enum Mode {
    /** Every input is finished when the run starts. The run ends. */
    BATCH,
    /** Inputs keep growing. The run does not end until it is stopped. Flink only. */
    STREAMING
}
