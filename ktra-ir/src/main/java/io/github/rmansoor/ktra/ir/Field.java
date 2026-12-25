package io.github.rmansoor.ktra.ir;

import java.util.Objects;

/**
 * A named, typed column of a node's output, with the metadata Kettle keeps on a field and uses when it writes the
 * value as text.
 *
 * @param length    Kettle's field length, or null when it has none. A string is padded or cut to it; a number with no
 *                  mask is written with zeros to it. A length of zero or less counts as none
 * @param precision Kettle's field precision (number of decimals), or null when it has none
 * @param mask      Kettle's conversion mask, such as {@code yyyy-MM-dd} or {@code #,##0.00}, or null
 */
public record Field(String name, DataType type, Integer length, Integer precision, String mask) {

    public Field {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(type, "type");
        length = length == null || length <= 0 ? null : length;
        precision = precision == null || precision < 0 ? null : precision;
        mask = mask == null || mask.isEmpty() ? null : mask;
    }

    public Field(String name, DataType type) {
        this(name, type, null, null, null);
    }

    /** The same field under another name, as Kettle keeps the metadata of a renamed field. */
    public Field named(String newName) {
        return new Field(newName, type, length, precision, mask);
    }

    /** True when the name and the type are the same. Metadata does not matter for the layout of rows. */
    public boolean sameLayout(Field other) {
        return name.equals(other.name) && type == other.type;
    }
}
