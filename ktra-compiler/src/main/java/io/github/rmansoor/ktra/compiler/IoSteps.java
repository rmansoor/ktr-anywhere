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
                c.warn(s.name(), "Field '" + name + "': number format '" + format + "' is ignored");
            }
            if (type == DataType.DATE && Xml.isBlank(format)) {
                format = "yyyy/MM/dd HH:mm:ss.SSS";
                c.info(s.name(), "Field '" + name + "': no date format, using the Kettle default " + format);
            }
            fields.add(new Node.CsvField(name, type, type == DataType.DATE ? format : null,
                    trim(Xml.text(f, "trim_type", "none"))));
        }
        if (fields.isEmpty()) {
            c.error(s.name(), "The field list is empty. Press 'Get fields' in Spoon and save");
            ok = false;
        }
        if (!ok) {
            return null;
        }
        return new Node.CsvSource(s.name(), path, c.text(el, "separator", ","), c.text(el, "enclosure", "\""),
                Xml.yes(el, "header"), fields);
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
            if (Xml.yes(file, "is_command") || Xml.yes(file, "servlet_output")) {
                c.error(s.name(), "Piping to a command or a servlet is not supported");
                ok = false;
            }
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
        String enc = c.text(el, "encoding");
        if (!Xml.isBlank(enc) && !isUtf8(enc)) {
            c.warn(s.name(), "Encoding '" + enc + "' is ignored. The output is written as UTF-8");
        }
        if ("DOS".equalsIgnoreCase(Xml.text(el, "format", "").trim())) {
            c.warn(s.name(), "Line ending 'DOS' is ignored. Lines end with LF");
        }
        List<String> fields = new ArrayList<>();
        for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
            fields.add(Xml.text(f, "name", "").trim());
        }
        if (!ok) {
            return null;
        }
        c.info(s.name(), "The output is written as a directory of part files at '" + path + "', not as one file");
        return new Node.TextSink(s.name(), path, c.text(el, "separator", ","), c.text(el, "enclosure", "\""),
                Xml.yes(el, "header"), fields);
    }
}
