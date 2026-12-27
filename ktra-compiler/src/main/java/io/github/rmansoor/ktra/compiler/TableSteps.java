// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.compiler;

import io.github.rmansoor.ktra.ir.DataType;
import io.github.rmansoor.ktra.ir.Field;
import io.github.rmansoor.ktra.ir.Node;
import org.w3c.dom.Element;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

/** Table Input and Table Output, as queries and inserts on tables of the warehouse. */
final class TableSteps {

    /** One to three dot-separated name parts, such as catalog.schema.table. */
    private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z0-9_$\\-]+(\\.[A-Za-z0-9_$\\-]+){0,2}");

    private TableSteps() {
    }

    static Map<String, Ctx.Conn> connections(Element root) {
        Map<String, Ctx.Conn> out = new HashMap<>();
        for (Element c : Xml.children(root, "connection")) {
            String name = Xml.text(c, "name", "").trim();
            out.put(name, new Ctx.Conn(name, Xml.text(c, "type", "").trim(), Xml.text(c, "server", "").trim()));
        }
        return out;
    }

    /** Finds the Table Input steps without compiling the transformation. */
    static List<TableInputRef> scan(Element root, Map<String, String> parameters) {
        // The parameter defaults, read as the compiler reads them: inside <info>, as Kettle does.
        Map<String, String> values = new HashMap<>();
        for (Element p : Xml.children(Xml.child(Xml.child(root, "info"), "parameters"), "parameter")) {
            String name = Xml.text(p, "name");
            String dflt = Xml.text(p, "default_value");
            if (!Xml.isBlank(name) && dflt != null) {
                values.put(name, dflt);
            }
        }
        values.putAll(parameters);
        Vars vars = new Vars(values);
        Map<String, Ctx.Conn> conns = connections(root);
        List<TableInputRef> out = new ArrayList<>();
        for (Element s : Xml.children(root, "step")) {
            String type = Xml.text(s, "type", "").trim();
            String template;
            String resolved;
            if ("TableInput".equals(type)) {
                template = Xml.text(s, "sql", "");
                resolved = Xml.yes(s, "variables_active") ? vars.apply(template) : template;
            } else if ("DBLookup".equals(type)) {
                // The columns a Database Lookup returns are described like a Table Input query.
                template = dbLookupQuery(s, x -> x);
                resolved = dbLookupQuery(s, vars::apply);
            } else {
                continue;
            }
            Ctx.Conn conn = conns.get(Xml.text(s, "connection", "").trim());
            out.add(new TableInputRef(Xml.text(s, "name", "").trim(), template, clean(resolved),
                    conn == null ? "" : conn.name(), conn == null ? "" : conn.type(),
                    conn == null ? "" : vars.apply(conn.server())));
        }
        return out;
    }

    /** A query without the trailing semicolon, so that it can be used inside a subquery. */
    static String clean(String sql) {
        String t = sql.strip();
        while (t.endsWith(";")) {
            t = t.substring(0, t.length() - 1).stripTrailing();
        }
        return t;
    }

    private static boolean connectionOk(Ctx c, KtrCompiler.StepInfo s) {
        String name = Xml.text(s.el(), "connection", "").trim();
        Ctx.Conn conn = c.connections.get(name);
        if (conn == null) {
            c.error(s.name(), "The connection '" + name + "' is not defined in the transformation");
            return false;
        }
        if (!"DATABRICKS".equalsIgnoreCase(conn.type()) && !c.options.allowForeignConnections()) {
            c.error(s.name(), "The connection '" + name + "' is a " + conn.type() + " connection. The query would "
                    + "run on the Databricks warehouse, not on that database, and SQL written for another "
                    + "database often does not work there. Use a Databricks connection, or compile with "
                    + "--allow-foreign-connections if the SQL is valid on Databricks");
            return false;
        }
        return true;
    }

    static Node tableInput(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = connectionOk(c, s);
        if (Xml.yes(el, "execute_each_row")) {
            c.error(s.name(), "'Execute for each row' is not supported");
            ok = false;
        }
        if (!Xml.isBlank(Xml.text(el, "lookup"))) {
            c.error(s.name(), "Insert data from another step is not supported");
            ok = false;
        }
        String template = Xml.text(el, "sql", "");
        if (Xml.isBlank(template)) {
            c.error(s.name(), "The query is empty");
            return null;
        }
        String sql = clean(Xml.yes(el, "variables_active") ? c.vars.apply(template) : template);
        int limit = 0;
        try {
            limit = Integer.parseInt(c.text(el, "limit", "0").trim().isEmpty() ? "0" : c.text(el, "limit", "0").trim());
        } catch (NumberFormatException e) {
            c.error(s.name(), "The row limit is not a number");
            ok = false;
        }
        SchemaSidecar.Entry entry = c.options.sidecar().steps().get(s.name());
        if (entry == null) {
            c.error(s.name(), "The columns of this query are not known. Run: ktra schema <file>");
            return null;
        }
        if (!entry.sqlHash().equals(SchemaSidecar.hash(template))) {
            c.error(s.name(), "The query changed since the schema was saved. Run: ktra schema <file>");
            return null;
        }
        List<Field> fields = new ArrayList<>();
        for (SchemaSidecar.Column col : entry.fields()) {
            try {
                if (Xml.isBlank(col.source())) {
                    fields.add(new Field(col.name(), DataType.fromKettle(col.type())));
                    continue;
                }
                // The length, precision and mask Kettle gives the column, from its database type.
                Field f = KettleJdbcTypes.field(col.name(), col.source());
                if (!f.type().kettleName().equalsIgnoreCase(col.type().trim())) {
                    c.warn(s.name(), "Column '" + col.name() + "' (" + col.source() + ") was saved as " + col.type()
                            + "; Kettle reads it as " + f.type().kettleName() + ", which is used. Run: ktra schema "
                            + "<file> to save it again");
                }
                fields.add(f);
            } catch (IllegalArgumentException e) {
                c.error(s.name(), "Column '" + col.name() + "': " + e.getMessage());
                ok = false;
            }
        }
        return ok ? new Node.TableSource(s.name(), sql, fields, limit) : null;
    }

    static Node tableOutput(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = connectionOk(c, s);
        String[] refused = {"partitioning_enabled", "tablename_in_field", "tablename_in_table", "ignore_errors",
                "return_keys"};
        for (String flag : refused) {
            if (Xml.yes(el, flag)) {
                c.error(s.name(), "The option '" + flag + "' is not supported");
                ok = false;
            }
        }
        String schema = c.text(el, "schema", "").trim();
        String table = c.text(el, "table", "").trim();
        String full = schema.isEmpty() ? table : schema + "." + table;
        if (table.isEmpty() || !TABLE_NAME.matcher(full).matches()) {
            c.error(s.name(), "The table name '" + full + "' is not valid. Use up to three parts, such as "
                    + "catalog.schema.table, with letters, digits, _, $ and - only");
            ok = false;
        }
        List<Node.ColumnMapping> cols = new ArrayList<>();
        if (Xml.yes(el, "specify_fields")) {
            for (Element f : Xml.children(Xml.child(el, "fields"), "field")) {
                cols.add(new Node.ColumnMapping(Xml.text(f, "column_name", "").trim(),
                        Xml.text(f, "stream_name", "").trim()));
            }
            if (cols.isEmpty()) {
                c.error(s.name(), "'Specify database fields' is on, but no fields are listed");
                ok = false;
            }
        }
        return ok ? new Node.TableSink(s.name(), full, Xml.yes(el, "truncate"), cols) : null;
    }

    /**
     * Insert/Update: keys with = or = ~NULL, and values with their update flag. Kettle's key field names the stream
     * field and its "field" the table column; a value's name is the table column and its "rename" the stream field.
     */
    static Node insertUpdate(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = connectionOk(c, s);
        Element lookup = Xml.child(el, "lookup");
        String schema = c.text(lookup, "schema", "").trim();
        String table = c.text(lookup, "table", "").trim();
        String full = schema.isEmpty() ? table : schema + "." + table;
        if (table.isEmpty() || !TABLE_NAME.matcher(full).matches()) {
            c.error(s.name(), "The table name '" + full + "' is not valid. Use up to three parts, such as "
                    + "catalog.schema.table, with letters, digits, _, $ and - only");
            ok = false;
        }
        List<Node.UpsertKey> keys = new ArrayList<>();
        for (Element k : Xml.children(lookup, "key")) {
            String stream = Xml.text(k, "name", "").trim();
            String column = Xml.text(k, "field", "").trim();
            String cond = Xml.text(k, "condition", "=").trim();
            if (!cond.equals("=") && !cond.equals("= ~NULL")) {
                c.error(s.name(), "Key '" + column + "': the comparison '" + cond + "' is not supported. Use = or "
                        + "= ~NULL");
                ok = false;
                continue;
            }
            keys.add(new Node.UpsertKey(column, stream, cond.equals("= ~NULL")));
        }
        List<Node.UpsertValue> values = new ArrayList<>();
        for (Element v : Xml.children(lookup, "value")) {
            String column = Xml.text(v, "name", "").trim();
            String stream = Xml.text(v, "rename", "").trim();
            values.add(new Node.UpsertValue(column, stream.isEmpty() ? column : stream, !Xml.isBlank(Xml.text(v,
                    "update")) ? Xml.yes(v, "update") : true));
        }
        if (keys.isEmpty() || values.isEmpty()) {
            c.error(s.name(), "Insert/Update needs at least one key and one update field");
            ok = false;
        }
        return ok ? new Node.UpsertSink(s.name(), full, keys, values, Xml.yes(el, "update_bypassed")) : null;
    }

    /** The query whose columns a Database Lookup returns: its values from its table. */
    static String dbLookupQuery(Element step, java.util.function.UnaryOperator<String> vars) {
        Element lookup = Xml.child(step, "lookup");
        String schema = vars.apply(Xml.text(lookup, "schema", "")).trim();
        String table = vars.apply(Xml.text(lookup, "table", "")).trim();
        String full = schema.isEmpty() ? table : schema + "." + table;
        List<String> cols = new ArrayList<>();
        for (Element v : Xml.children(lookup, "value")) {
            cols.add("`" + Xml.text(v, "name", "").trim().replace("`", "``") + "`");
        }
        return "SELECT " + String.join(", ", cols) + " FROM " + full;
    }

    private static final java.util.Set<String> DB_CONDITIONS = java.util.Set.of("=", "<>", "<", "<=", ">", ">=",
            "LIKE", "BETWEEN", "IS NULL", "IS NOT NULL");

    /**
     * Database Lookup on the warehouse. The returned columns must be in the saved schema (ktra schema), which also
     * lets the run check them for drift. The order-by text is used as written: Kettle does not replace variables in
     * it.
     */
    static Node dbLookup(Ctx c, KtrCompiler.StepInfo s) {
        Element el = s.el();
        boolean ok = connectionOk(c, s);
        Element lookup = Xml.child(el, "lookup");
        String schema = c.text(lookup, "schema", "").trim();
        String table = c.text(lookup, "table", "").trim();
        String full = schema.isEmpty() ? table : schema + "." + table;
        if (table.isEmpty() || !TABLE_NAME.matcher(full).matches()) {
            c.error(s.name(), "The table name '" + full + "' is not valid. Use up to three parts, such as "
                    + "catalog.schema.table, with letters, digits, _, $ and - only");
            ok = false;
        }
        List<Node.DbKey> keys = new ArrayList<>();
        for (Element k : Xml.children(lookup, "key")) {
            String cond = Xml.text(k, "condition", "=").trim().toUpperCase(java.util.Locale.ROOT);
            if (!DB_CONDITIONS.contains(cond)) {
                c.error(s.name(), "Key '" + Xml.text(k, "field", "") + "': the comparison '" + cond + "' is not "
                        + "supported");
                ok = false;
                continue;
            }
            keys.add(new Node.DbKey(Xml.text(k, "field", "").trim(), cond, Xml.text(k, "name", "").trim(),
                    Xml.text(k, "name2", "").trim()));
        }
        List<Node.DbValue> values = new ArrayList<>();
        List<String> declared = new ArrayList<>();
        for (Element v : Xml.children(lookup, "value")) {
            String dflt = c.text(v, "default");
            values.add(new Node.DbValue(Xml.text(v, "name", "").trim(), Xml.text(v, "rename", "").trim(),
                    Xml.isBlank(dflt) ? null : dflt));
            declared.add(Xml.text(v, "type", "").trim());
        }
        if (keys.isEmpty() || values.isEmpty()) {
            c.error(s.name(), "Database Lookup needs at least one key and one value");
            ok = false;
        }
        SchemaSidecar.Entry entry = c.options.sidecar().steps().get(s.name());
        if (entry == null) {
            c.error(s.name(), "The columns of the looked-up table are not known. Run: ktra schema <file>");
            return null;
        }
        if (!entry.sqlHash().equals(SchemaSidecar.hash(dbLookupQuery(el, x -> x)))) {
            c.error(s.name(), "The lookup changed since the schema was saved. Run: ktra schema <file>");
            return null;
        }
        List<Field> fields = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            Node.DbValue v = values.get(i);
            SchemaSidecar.Column col = entry.fields().stream().filter(x -> x.name().equalsIgnoreCase(v.column()))
                    .findFirst().orElse(null);
            if (col == null || Xml.isBlank(col.source())) {
                c.error(s.name(), "Value '" + v.column() + "' is not in the saved schema. Run: ktra schema <file>");
                ok = false;
                continue;
            }
            // At run time PDI 10.1 gives the value the type set in the step (converting the column to it), no
            // length, and the type's default mask; the column's own size is not kept (checked with a row listener).
            DataType type;
            try {
                type = declared.get(i).isEmpty() ? KettleJdbcTypes.field(v.outputName(), col.source()).type()
                        : DataType.fromKettle(declared.get(i));
            } catch (IllegalArgumentException e) {
                c.error(s.name(), "Value '" + v.column() + "': " + e.getMessage());
                ok = false;
                continue;
            }
            fields.add(switch (type) {
                case INTEGER -> new Field(v.outputName(), type, null, 0, KettleJdbcTypes.INTEGER_MASK);
                case NUMBER -> new Field(v.outputName(), type, null, null, KettleJdbcTypes.NUMBER_MASK);
                case BIGNUMBER -> new Field(v.outputName(), type, null, null, KettleJdbcTypes.BIG_NUMBER_MASK);
                default -> new Field(v.outputName(), type);
            });
        }
        if (Xml.yes(el, "cache")) {
            c.warn(s.name(), "The cache is not used: every row is looked up in the table as it is when the run starts");
        }
        return ok ? new Node.DbLookup(s.name(), full, keys, values, Xml.text(lookup, "orderby", ""),
                Xml.yes(lookup, "fail_on_multiple"), Xml.yes(lookup, "eat_row_on_failure"), fields) : null;
    }
}
