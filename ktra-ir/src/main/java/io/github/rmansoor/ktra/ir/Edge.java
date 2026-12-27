// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import java.util.Objects;

/** A data hop from an output port of one node to an input port of another. */
public record Edge(String from, String fromPort, String to, String toPort) {
    public static final String OUT = "out";
    public static final String IN = "in";
    public static final String TRUE = "true";
    public static final String FALSE = "false";
    public static final String LEFT = "left";
    public static final String RIGHT = "right";
    public static final String DEFAULT = "default";
    public static final String CASE_PREFIX = "case:";
    public static final String HEAD = "head";
    public static final String TAIL = "tail";
    /** The rows a Stream Lookup looks values up in. */
    public static final String LOOKUP = "lookup";

    public Edge {
        Objects.requireNonNull(from, "from");
        Objects.requireNonNull(to, "to");
        fromPort = fromPort == null ? OUT : fromPort;
        toPort = toPort == null ? IN : toPort;
    }

    public static Edge of(String from, String to) {
        return new Edge(from, OUT, to, IN);
    }
}
