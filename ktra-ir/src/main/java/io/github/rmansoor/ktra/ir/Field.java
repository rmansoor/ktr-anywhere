package io.github.rmansoor.ktra.ir;

import java.util.Objects;

/** A named, typed column of a node's output. */
public record Field(String name, DataType type) {
    public Field {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
    }
}
