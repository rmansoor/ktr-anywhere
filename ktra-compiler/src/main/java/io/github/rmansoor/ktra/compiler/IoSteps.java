// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Node;
import org.w3c.dom.Element;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** CSV Input and Text File Output. */
final class IoSteps {

    private IoSteps() {
    }

    static Node csvInput(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = true;
        if (!Xml.isBlank(Xml.text(el, "filename_field"))) {
            c.error(s.name(), "'The filename is defined in a field' is not supported");
            ok = false;
        }
        if (!Xml.isBlank(Xml.text(el, "rownum_field"))) {
            c.error(s.name(), "'Row number field' is not supported");
            ok = false;
        }
        if (Xml.yes(el, "include_filename")) {
            c.error(s.name(), "'Include filename in output' is not supported");
            ok = false;
        }
        String path = c.text(el, "filename");
        if (Xml.isBlank(path)) {
            c.error(s.name(), "No file name");
            ok = false;
        }
        String enc = c.text(el, "encoding");
        if (!Xml.isBlank(enc) && !isUtf8(enc)) {
            c.warn(s.name(), "Encoding '" + enc + "' is ignored. The file is read as UTF-8");
        }
        List<Node.CsvField> fields = parseFields(c, s);
        if (fields == null) {
            ok = false;
        }
        if (!ok) {
            return null;
        }
        return new Node.CsvSource(s.name(), path, c.text(el, "separator", ","), c.text(el, "enclosure", "\""),
                Xml.yes(el, "header"), fields);
    }

    /** The columns of a delimited file, or null after reporting an error. */
    static List<Node.CsvField> parseFields(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = true;
        List<Node.CsvField> fields = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            DataType type = DataType.fromKettle(Xml.text(f, "type", "String"));
            String format = c.text(f, "format");
            if (type == DataType.NUMBER || type == DataType.BIGNUMBER) {
                String dec = Xml.text(f, "decimal", "");
                if (!dec.isEmpty() && !dec.equals(".")) {
                    c.error(s.name(), "Field '" + name + "': decimal symbol '" + dec + "' is not supported");
                    ok = false;
                }
            }
            if (type != DataType.DATE && !Xml.isBlank(format) && type != DataType.STRING) {
                c.warn(s.name(), "Field '" + name + "': the number format '" + format + "' is not used to read "
                        + "the file: numbers are read as plain digits with a point. It is used, as in Kettle, when the "
                        + "value is written as text");
            }
            if (type == DataType.DATE && Xml.isBlank(format)) {
                format = "yyyy/MM/dd HH:mm:ss.SSS";
                c.info(s.name(), "Field '" + name + "': no date format, using the Kettle default " + format);
            }
            if (!Xml.isBlank(Xml.text(f, "nullif")) || !Xml.isBlank(Xml.text(f, "ifnull"))) {
                c.error(s.name(), "Field '" + name + "': 'Null if' and 'Default' are not supported");
                ok = false;
            }
            // Kettle keeps the format, length and precision on the field; a text output uses them.
            String mask = type == DataType.STRING || type == DataType.BOOLEAN ? null : format;
            fields.add(new Node.CsvField(name, type, mask, trim(Xml.text(f, "trim_type", "none")),
                    intOrNull(Xml.text(f, "length")), intOrNull(Xml.text(f, "precision"))));
        }
        if (fields.isEmpty()) {
            c.error(s.name(), "The field list is empty. Press 'Get fields' in Spoon and save");
            ok = false;
        }
        return ok ? fields : null;
    }

    /** Text File Input, for one delimited file. Fixed width files, file masks and filters are refused. */
    static Node textFileInput(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        Element file = Xml.child(el, "file");
        boolean ok = true;
        String[] refused = {"accept_filenames", "include", "rownum", "rownumByFile", "footer",
                "line_wrapped", "layout_paged"};
        // Kettle skips empty lines when noempty is Y or missing (its default). Kept empty lines would be rows of
        // NULLs, which the engines' CSV readers do not produce.
        if ("N".equalsIgnoreCase(Xml.text(el, "noempty", "").trim())) {
            c.error(s.name(), "Keeping empty lines (\"Skip empty lines\" off) is not supported. Empty lines are "
                    + "skipped");
            ok = false;
        }
        for (String flag : refused) {
            if (Xml.yes(el, flag)) {
                c.error(s.name(), "The option '" + flag + "' is not supported");
                ok = false;
            }
        }
        if (!Xml.isBlank(Xml.text(el, "escapechar"))) {
            c.error(s.name(), "An escape character is not supported");
            ok = false;
        }
        if (!Xml.children(Xml.child(el, "filters"), "filter").isEmpty()) {
            c.error(s.name(), "Filters are not supported");
            ok = false;
        }
        if (Xml.children(el, "file").size() != 1 || file == null) {
            c.error(s.name(), "Exactly one file entry is supported");
            return null;
        }
        if (!"CSV".equalsIgnoreCase(Xml.text(file, "type", "CSV").trim())) {
            c.error(s.name(), "Only delimited (CSV) files are supported, not fixed width");
            ok = false;
        }
        if (!Xml.isBlank(Xml.text(file, "filemask")) || !Xml.isBlank(Xml.text(file, "exclude_filemask"))
                || Xml.yes(file, "include_subfolders")) {
            c.error(s.name(), "File masks and sub folders are not supported. Give the exact file or folder name");
            ok = false;
        }
        String compression = Xml.text(file, "compression", "None").trim();
        if (!compression.equalsIgnoreCase("None")) {
            c.error(s.name(), "Compression '" + compression + "' is not supported");
            ok = false;
        }
        boolean header = Xml.yes(el, "header");
        if (header && !"1".equals(Xml.text(el, "nr_headerlines", "1").trim())) {
            c.error(s.name(), "Only one header line is supported");
            ok = false;
        }
        String path = c.text(file, "name");
        if (Xml.isBlank(path)) {
            c.error(s.name(), "No file name");
            ok = false;
        }
        String enc = c.text(el, "encoding");
        if (!Xml.isBlank(enc) && !isUtf8(enc)) {
            c.warn(s.name(), "Encoding '" + enc + "' is ignored. The file is read as UTF-8");
        }
        List<Node.CsvField> fields = parseFields(c, s);
        if (fields == null || !ok) {
            return null;
        }
        return new Node.CsvSource(s.name(), path, c.text(el, "separator", ","), c.text(el, "enclosure", "\""),
                header, fields);
    }

    private static boolean isUtf8(String enc) {
        String e = enc.trim().toLowerCase(Locale.ROOT);
        return e.equals("utf-8") || e.equals("utf8");
    }

    private static Node.Trim trim(String t) {
        return switch (t.trim().toLowerCase(Locale.ROOT)) {
            case "left" -> Node.Trim.LEFT;
            case "right" -> Node.Trim.RIGHT;
            case "both" -> Node.Trim.BOTH;
            default -> Node.Trim.NONE;
        };
    }

    static Node textFileOutput(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        Element file = Xml.child(el, "file");
        boolean ok = true;
        if (Xml.yes(el, "fileNameInField")) {
            c.error(s.name(), "'Accept file name from field' is not supported");
            ok = false;
        }
        if (file != null) {
            if (Xml.yes(file, "append")) {
                c.error(s.name(), "'Append' is not supported. The output replaces the target");
                ok = false;
            }
            if (Xml.yes(file, "split") && !"0".equals(Xml.text(file, "splitevery", "0").trim())) {
                c.error(s.name(), "'Split every n rows' is not supported");
                ok = false;
            }
            if (Xml.yes(file, "add_date") || Xml.yes(file, "add_time") || Xml.yes(file, "haspartno")) {
                c.error(s.name(), "Adding the date, the time or a part number to the file name is not supported");
                ok = false;
            }
            if (Xml.yes(file, "pad")) {
                c.error(s.name(), "Padding fields to their length is not supported");
                ok = false;
            }
            if (Xml.yes(file, "is_command") || Xml.yes(file, "servlet_output")) {
                c.error(s.name(), "Piping to a command or a servlet is not supported");
                ok = false;
            }
        }
        if (Xml.yes(el, "enclosure_forced") || Xml.yes(el, "enclosure_fix_disabled")) {
            c.error(s.name(), "'Force the enclosure around fields' and 'Disable the enclosure fix' are not "
                    + "supported. The output encloses a value only when it contains the separator or the enclosure");
            ok = false;
        }
        if (file != null && Xml.yes(file, "fast_dump")) {
            c.error(s.name(), "'Fast data dump' is not supported");
            ok = false;
        }
        String compression = Xml.text(el, "compression", "None").trim();
        if (!compression.equalsIgnoreCase("None")) {
            c.error(s.name(), "Compression '" + compression + "' is not supported");
            ok = false;
        }
        String path = file == null ? null : c.text(file, "name");
        if (Xml.isBlank(path)) {
            c.error(s.name(), "No file name");
            ok = false;
        }
        // Kettle spells this element "extention". It writes NAME.EXTENSION; ktra writes a folder with that name.
        String extension = file == null ? null : c.text(file, "extention");
        if (!Xml.isBlank(extension) && !Xml.isBlank(path)) {
            path = path + "." + extension.trim();
        }
        String enc = c.text(el, "encoding");
        if (!Xml.isBlank(enc) && !isUtf8(enc)) {
            c.warn(s.name(), "Encoding '" + enc + "' is ignored. The output is written as UTF-8");
        }
        // Kettle: DOS is CR LF (the default of a new step), UNIX is LF, a missing format is the server's line end.
        String lineFormat = Xml.text(el, "format", "").trim();
        boolean crlf = lineFormat.equalsIgnoreCase("DOS");
        if (!crlf && !lineFormat.isEmpty() && !lineFormat.equalsIgnoreCase("UNIX")) {
            c.error(s.name(), "The line ending '" + lineFormat + "' is not supported. Use DOS (CR LF) or UNIX (LF)");
            ok = false;
        }
        List<String> fields = new ArrayList<>();
        List<Node.OutputField> options = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            String name = Xml.text(f, "name", "").trim();
            fields.add(name);
            String format = c.text(f, "format");
            // Spoon's "Get fields" writes the default symbols; others change how numbers look and are not supported.
            String dec = Xml.text(f, "decimal", "").trim();
            String group = Xml.text(f, "group", "").trim();
            if (!dec.isEmpty() && !dec.equals(".") || !group.isEmpty() && !group.equals(",")) {
                c.error(s.name(), "Field '" + name + "': the decimal symbol '" + dec + "' and grouping symbol '"
                        + group + "' are not supported. Use . and , (or leave them empty)");
                ok = false;
            }
            if (format != null && format.contains("\u00a4")) {
                c.error(s.name(), "Field '" + name + "': a currency sign in the format is not supported");
                ok = false;
            }
            if (!Xml.text(f, "trim_type", "none").trim().equalsIgnoreCase("none")) {
                c.error(s.name(), "Field '" + name + "': trimming in the output is not supported");
                ok = false;
            }
            options.add(new Node.OutputField(name, format, intOrNull(Xml.text(f, "length")),
                    intOrNull(Xml.text(f, "precision")), c.text(f, "nullif")));
        }
        if (!ok) {
            return null;
        }
        c.info(s.name(), "The output is written as a directory of part files at '" + path + "', not as one file");
        return new Node.TextSink(s.name(), path, c.text(el, "separator", ","), c.text(el, "enclosure", "\""),
                Xml.yes(el, "header"), fields, options, crlf);
    }

    /** A Kettle length or precision: a number, or null when it is empty, not a number or negative. */
    static Integer intOrNull(String text) {
        if (text == null || text.isBlank()) {
            return null;
        }
        try {
            int v = Integer.parseInt(text.trim());
            return v < 0 ? null : v;
        } catch (NumberFormatException e) {
            return null;
        }
    }
}
