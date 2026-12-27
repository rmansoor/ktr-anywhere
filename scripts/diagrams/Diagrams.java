// SPDX-License-Identifier: Apache-2.0
import javax.imageio.ImageIO;
import java.awt.BasicStroke;
import java.awt.Color;
import java.awt.Font;
import java.awt.FontMetrics;
import java.awt.Graphics2D;
import java.awt.RenderingHints;
import java.awt.geom.Path2D;
import java.awt.geom.RoundRectangle2D;
import java.awt.image.BufferedImage;
import java.io.File;
import java.util.ArrayList;
import java.util.List;

/**
 * Draws the diagrams of docs/images with plain Java2D, so no diagram tool is needed.
 *
 * usage: java scripts/diagrams/Diagrams.java docs/images
 */
public class Diagrams {

    static final Color INK = new Color(0x1F2933);
    static final Color MUTED = new Color(0x52606D);
    static final Color LINE = new Color(0x7B8794);
    static final Color KETTLE = new Color(0xFDEBD3);
    static final Color KETTLE_EDGE = new Color(0xD9822B);
    static final Color KTRA = new Color(0xDCEEFB);
    static final Color KTRA_EDGE = new Color(0x2680C2);
    static final Color ENGINE = new Color(0xE3F9E5);
    static final Color ENGINE_EDGE = new Color(0x3F9142);
    static final Color DATA = new Color(0xF0F4F8);
    static final Color DATA_EDGE = new Color(0x829AB1);
    static final Color NOTE = new Color(0xFFFBEA);
    static final Color NOTE_EDGE = new Color(0xCB6E17);

    final BufferedImage img;
    final Graphics2D g;

    Diagrams(int w, int h) {
        img = new BufferedImage(w, h, BufferedImage.TYPE_INT_RGB);
        g = img.createGraphics();
        g.setRenderingHint(RenderingHints.KEY_ANTIALIASING, RenderingHints.VALUE_ANTIALIAS_ON);
        g.setRenderingHint(RenderingHints.KEY_TEXT_ANTIALIASING, RenderingHints.VALUE_TEXT_ANTIALIAS_ON);
        g.setRenderingHint(RenderingHints.KEY_RENDERING, RenderingHints.VALUE_RENDER_QUALITY);
        g.setColor(Color.WHITE);
        g.fillRect(0, 0, w, h);
    }

    static Font font(int style, int size) {
        return new Font("SansSerif", style, size);
    }

    void title(String text, String sub) {
        g.setColor(INK);
        g.setFont(font(Font.BOLD, 26));
        g.drawString(text, 30, 42);
        if (sub != null) {
            g.setColor(MUTED);
            g.setFont(font(Font.PLAIN, 15));
            g.drawString(sub, 30, 66);
        }
    }

    /** A box with a bold heading and lines of smaller text. */
    void box(int x, int y, int w, int h, Color fill, Color edge, String head, String... lines) {
        g.setColor(fill);
        g.fill(new RoundRectangle2D.Double(x, y, w, h, 16, 16));
        g.setColor(edge);
        g.setStroke(new BasicStroke(2f));
        g.draw(new RoundRectangle2D.Double(x, y, w, h, 16, 16));
        g.setColor(INK);
        g.setFont(font(Font.BOLD, 16));
        int ty = y + 26;
        for (String l : wrap(head, w - 24, g.getFontMetrics())) {
            g.drawString(l, x + 12, ty);
            ty += 20;
        }
        g.setFont(font(Font.PLAIN, 13));
        g.setColor(MUTED);
        ty += 2;
        for (String line : lines) {
            for (String l : wrap(line, w - 24, g.getFontMetrics())) {
                g.drawString(l, x + 12, ty);
                ty += 17;
            }
        }
    }

    /** A labelled frame around a group of boxes. */
    void group(int x, int y, int w, int h, Color edge, String label) {
        g.setColor(edge);
        g.setStroke(new BasicStroke(1.5f, BasicStroke.CAP_ROUND, BasicStroke.JOIN_ROUND, 1f, new float[] {7f, 6f}, 0f));
        g.draw(new RoundRectangle2D.Double(x, y, w, h, 22, 22));
        g.setFont(font(Font.BOLD, 14));
        FontMetrics fm = g.getFontMetrics();
        g.setColor(Color.WHITE);
        g.fillRect(x + 16, y - 10, fm.stringWidth(label) + 12, 20);
        g.setColor(edge);
        g.drawString(label, x + 22, y + 5);
    }

    /** An arrow through the given points, with an optional label at the middle of the first segment. */
    void arrow(String label, int... pts) {
        g.setColor(LINE);
        g.setStroke(new BasicStroke(2.2f, BasicStroke.CAP_ROUND, BasicStroke.JOIN_ROUND));
        Path2D p = new Path2D.Double();
        p.moveTo(pts[0], pts[1]);
        for (int i = 2; i < pts.length; i += 2) {
            p.lineTo(pts[i], pts[i + 1]);
        }
        g.draw(p);
        int n = pts.length;
        double ax = pts[n - 2], ay = pts[n - 1], bx = pts[n - 4], by = pts[n - 3];
        double ang = Math.atan2(ay - by, ax - bx);
        Path2D head = new Path2D.Double();
        head.moveTo(ax, ay);
        head.lineTo(ax - 12 * Math.cos(ang - 0.4), ay - 12 * Math.sin(ang - 0.4));
        head.lineTo(ax - 12 * Math.cos(ang + 0.4), ay - 12 * Math.sin(ang + 0.4));
        head.closePath();
        g.fill(head);
        if (label != null) {
            int mx = (pts[0] + pts[2]) / 2;
            int my = (pts[1] + pts[3]) / 2;
            g.setFont(font(Font.ITALIC, 12));
            FontMetrics fm = g.getFontMetrics();
            int w = fm.stringWidth(label);
            g.setColor(Color.WHITE);
            g.fillRect(mx - w / 2 - 4, my - 13, w + 8, 17);
            g.setColor(MUTED);
            g.drawString(label, mx - w / 2, my);
        }
    }

    void text(int x, int y, int size, Color c, String s) {
        g.setFont(font(Font.PLAIN, size));
        g.setColor(c);
        g.drawString(s, x, y);
    }

    void legend(int x, int y) {
        Object[][] items = {{KETTLE, KETTLE_EDGE, "Kettle / PDI 10.1 (unchanged)"}, {KTRA, KTRA_EDGE, "ktra (new code)"},
                {ENGINE, ENGINE_EDGE, "Engine"}, {DATA, DATA_EDGE, "Data and files"}};
        g.setFont(font(Font.PLAIN, 13));
        for (Object[] it : items) {
            g.setColor((Color) it[0]);
            g.fillRoundRect(x, y - 12, 18, 14, 5, 5);
            g.setColor((Color) it[1]);
            g.drawRoundRect(x, y - 12, 18, 14, 5, 5);
            g.setColor(INK);
            g.drawString((String) it[2], x + 26, y);
            x += g.getFontMetrics().stringWidth((String) it[2]) + 60;
        }
    }

    static List<String> wrap(String s, int width, FontMetrics fm) {
        List<String> out = new ArrayList<>();
        StringBuilder line = new StringBuilder();
        for (String word : s.split(" ")) {
            String next = line.isEmpty() ? word : line + " " + word;
            if (fm.stringWidth(next) > width && !line.isEmpty()) {
                out.add(line.toString());
                line = new StringBuilder(word);
            } else {
                line = new StringBuilder(next);
            }
        }
        if (!line.isEmpty()) {
            out.add(line.toString());
        }
        return out;
    }

    void save(File dir, String name) throws Exception {
        g.dispose();
        ImageIO.write(img, "png", new File(dir, name));
    }

    static void architecture(File dir) throws Exception {
        Diagrams d = new Diagrams(1600, 900);
        d.title("ktr-anywhere: architecture", "An unchanged Kettle transformation (.ktr) becomes SQL that Databricks "
                + "or Flink runs. No Kettle code runs on the engine.");
        d.group(30, 100, 330, 520, KETTLE_EDGE, "Design (as today)");
        d.box(55, 130, 280, 120, KETTLE, KETTLE_EDGE, "Spoon (PDI 10.1)", "Design and save the .ktr as always.",
                "ktra plugin: run configurations for Databricks and Flink targets; job entries wait for the run.");
        d.box(55, 280, 280, 92, KETTLE, KETTLE_EDGE, ".ktr / .kjb files", "Unchanged XML. Parameters and variables "
                + "work as in Kettle.");
        d.box(55, 402, 280, 92, KTRA, KTRA_EDGE, "ktra CLI (ktra.jar)", "check, plan, sql, run, schema, window, "
                + "target, jobs, stop");
        d.box(55, 524, 280, 76, DATA, DATA_EDGE, "NAME.ktra.json (sidecar)", "Saved Table Input schemas and Group By "
                + "windows, next to the .ktr");

        d.group(400, 100, 560, 520, KTRA_EDGE, "ktra: compile once, lower per engine");
        d.box(425, 130, 240, 140, KTRA, KTRA_EDGE, "Compiler (ktra-compiler)", "Reads the .ktr XML as PDI 10.1 does: "
                + "steps, hops, defaults, variables.", "Unsupported options are refused by name.");
        d.box(695, 130, 240, 140, KTRA, KTRA_EDGE, "Plan (ktra-ir)", "Engine-neutral graph of nodes, typed fields "
                + "with Kettle's length, precision and mask. Versioned JSON.");
        d.box(425, 300, 510, 120, KTRA, KTRA_EDGE, "SQL lowering (ktra-sql)", "Each step becomes SQL with Kettle's "
                + "rules: NULL handling, number and date text, enclosing, line ends, CSV line splitting, sequences, "
                + "MERGE for Insert/Update.", "Dialects: Databricks, Spark SQL, Flink SQL (batch and streaming).");
        d.box(425, 450, 240, 150, KTRA, KTRA_EDGE, "Databricks submitter", "SQL Statement Execution API. Schema "
                + "drift and host checks before a run. Polls each statement.");
        d.box(695, 450, 240, 150, KTRA, KTRA_EDGE, "Flink submitter", "SQL Gateway REST v3. Session, ADD JAR for "
                + "ktra functions, job ids, savepoints, stop.");

        d.group(1000, 100, 570, 520, ENGINE_EDGE, "Run (customer's environment)");
        d.box(1025, 130, 250, 150, ENGINE, ENGINE_EDGE, "Databricks SQL warehouse", "Serverless works: no user jars "
                + "needed. Batch.", "Reads Volumes and tables, writes files, Delta tables, MERGE.");
        d.box(1295, 130, 250, 150, ENGINE, ENGINE_EDGE, "Apache Flink 2.x", "Batch and streaming. Optional "
                + "ktra-flink-functions.jar for exact number text.", "Checkpoints, savepoints, restarts.");
        d.box(1025, 310, 250, 120, DATA, DATA_EDGE, "Unity Catalog Volumes", "CSV and text files in and out "
                + "(part files)");
        d.box(1025, 450, 250, 150, DATA, DATA_EDGE, "Delta tables", "Table Input queries; Table Output (INSERT, "
                + "OVERWRITE); Insert/Update (MERGE)");
        d.box(1295, 310, 250, 120, DATA, DATA_EDGE, "Kafka", "Consumer and Producer steps. SASL/SSL with secrets "
                + "by reference; exactly-once");
        d.box(1295, 450, 250, 150, DATA, DATA_EDGE, "Files", "Local, HDFS or object storage paths; a watched "
                + "folder in streaming mode");

        d.arrow("save", 195, 250, 195, 280);
        d.arrow("Run", 335, 190, 425, 190);
        d.arrow("compile", 335, 445, 380, 445, 380, 230, 425, 230);
        d.arrow(null, 665, 200, 695, 200);
        d.arrow(null, 815, 270, 815, 300);
        d.arrow(null, 545, 420, 545, 450);
        d.arrow(null, 815, 420, 815, 450);
        d.arrow(null, 545, 600, 545, 612, 978, 612, 978, 205, 1025, 205);
        d.arrow(null, 935, 500, 992, 500, 992, 296, 1420, 296, 1420, 280);
        d.text(700, 632, 12, MUTED, "SQL statements to the warehouse");
        d.text(1100, 291, 12, MUTED, "SQL job to the SQL Gateway");
        d.arrow(null, 195, 524, 195, 494);

        d.group(30, 660, 1540, 190, NOTE_EDGE, "Cross-cutting");
        d.box(55, 690, 360, 140, NOTE, NOTE_EDGE, "Kettle parity", "Each behavior is checked against real PDI 10.1 "
                + "(Pan) output: golden files in examples/*/kettle.", "Parity tests run every example on local Spark "
                + "4.0 and Flink 2.4; key examples also on Databricks serverless.");
        d.box(435, 690, 360, 140, NOTE, NOTE_EDGE, "Secrets by reference", "Tokens, Kafka passwords and keystores "
                + "are references (file:, env:), never values in a .ktr, plan, log or target file.",
                "Databricks OAuth or token; SASL/SSL for Kafka.");
        d.box(815, 690, 360, 140, NOTE, NOTE_EDGE, "Refuse, do not guess", "A step or option that would give other "
                + "results than Kettle is an error that names the step and option, before anything runs.",
                "Known differences are listed in the README.");
        d.box(1195, 690, 350, 140, NOTE, NOTE_EDGE, "Licensing", "All ktra code is new, Apache-2.0. PDI 10.1 and the "
                + "big-data plugin 10.1 (Apache-2.0) were read for behavior; PDI 11.1 (BSL) only read, never copied.");
        d.legend(30, 880);
        d.save(dir, "architecture.png");
    }

    static void spoonRun(File dir) throws Exception {
        Diagrams d = new Diagrams(1600, 580);
        d.title("A run from Spoon", "The designer keeps Spoon. Choosing a ktra run configuration sends the "
                + "transformation to Databricks or Flink instead of the local Kettle engine.");
        String[] heads = {"1. Design", "2. Choose target", "3. Compile", "4. Check", "5. Submit", "6. Follow"};
        String[][] lines = {
                {"Build the .ktr in Spoon 10.1 as today. Save it."},
                {"Run dialog: pick a run configuration such as \"Databricks prod\" or \"Flink streaming\" (Tools > "
                        + "Databricks and Flink targets)."},
                {"The plugin compiles the saved file to a plan and SQL. Errors name the step and the option."},
                {"Databricks: Table Input schemas against the warehouse (drift), connection host against the "
                        + "workspace."},
                {"Statements go to the SQL warehouse, or the job to the Flink SQL Gateway. Credentials come from "
                        + "references."},
                {"A ktra window shows each statement's state and the result. A job entry waits, then follows the "
                        + "success or failure hop."}};
        Color[] fills = {KETTLE, KETTLE, KTRA, KTRA, KTRA, KETTLE};
        Color[] edges = {KETTLE_EDGE, KETTLE_EDGE, KTRA_EDGE, KTRA_EDGE, KTRA_EDGE, KETTLE_EDGE};
        for (int i = 0; i < 6; i++) {
            int x = 30 + i * 260;
            d.box(x, 100, 230, 160, fills[i], edges[i], heads[i], lines[i]);
            if (i < 5) {
                d.arrow(null, x + 230, 180, x + 260, 180);
            }
        }
        d.box(290, 320, 470, 120, DATA, DATA_EDGE, "Example: a Databricks target",
                "Name: Databricks prod. Workspace URL and SQL warehouse id. Token location: file:~/.ktra/token or "
                        + "env:DATABRICKS_TOKEN.", "Saved in ~/.kettle/ktra-targets.json, the same list the CLI uses.");
        d.box(810, 320, 470, 120, DATA, DATA_EDGE, "Example: what the log shows",
                "INFO [Out]: The output is written as a directory of part files", "[Out] submitted 01f2...  PENDING  "
                        + "SUCCEEDED", "or: ERROR [Upsert]: Insert/Update got more than one row with the same key");
        d.arrow(null, 525, 320, 525, 290, 405, 290, 405, 260);
        d.arrow(null, 1045, 320, 1045, 290, 1445, 290, 1445, 260);
        d.text(30, 490, 15, MUTED, "Same steps without Spoon: java -jar ktra.jar run FILE.ktr --target-name "
                + "\"Databricks prod\" -P NAME=VALUE");
        d.legend(30, 545);
        d.save(dir, "spoon-run.png");
    }

    static void parity(File dir) throws Exception {
        Diagrams d = new Diagrams(1600, 720);
        d.title("How results are verified", "The same .ktr runs in real Kettle and in ktra; the outputs must be equal, "
                + "byte for byte where Kettle writes text.");
        d.box(40, 250, 260, 140, KETTLE, KETTLE_EDGE, "examples/NAME/*.ktr", "One small transformation per "
                + "behavior: formats, lines, select, sequence, types, upsert, ...");
        d.box(420, 110, 300, 150, KETTLE, KETTLE_EDGE, "Pan (PDI 10.1)", "scripts/kettle-goldens.sh runs every "
                + "example. For tables, a harness runs PDI's own steps against Databricks through JDBC.");
        d.box(420, 390, 300, 150, KTRA, KTRA_EDGE, "ktra", "Compiles and lowers the same file: Spark SQL, Flink SQL, "
                + "Databricks SQL.");
        d.box(840, 110, 300, 150, DATA, DATA_EDGE, "examples/NAME/kettle/*.txt", "Golden files: what Kettle wrote, "
                + "kept byte for byte (.gitattributes keeps CR LF)");
        d.box(840, 330, 300, 100, ENGINE, ENGINE_EDGE, "Local Spark 4.0 and Flink 2.4", "In every build and in CI");
        d.box(840, 450, 300, 100, ENGINE, ENGINE_EDGE, "Databricks serverless", "For key examples, before a story "
                + "is closed");
        d.box(1260, 250, 300, 150, NOTE, NOTE_EDGE, "Compare", "Parity tests (ktra-parity, ktra-parity-flink) "
                + "assert equal output. A difference fails the build.");
        d.arrow(null, 300, 300, 360, 300, 360, 185, 420, 185);
        d.arrow(null, 300, 340, 360, 340, 360, 465, 420, 465);
        d.arrow("writes", 720, 185, 840, 185);
        d.arrow("runs on", 720, 450, 780, 450, 780, 380, 840, 380);
        d.arrow(null, 780, 450, 780, 500, 840, 500);
        d.arrow(null, 1140, 185, 1200, 185, 1200, 300, 1260, 300);
        d.arrow(null, 1140, 380, 1200, 380, 1200, 350, 1260, 350);
        d.arrow(null, 1140, 500, 1210, 500, 1210, 370, 1260, 370);
        d.text(40, 620, 15, MUTED, "Facts found this way include: CSV Input skips empty lines and drops the first and "
                + "last character of an enclosed field; Select Values keeps up to 50 decimals for a number read from "
                + "a text file;");
        d.text(40, 642, 15, MUTED, "Table Input strings from Databricks are 255 long, so Text File Output pads them; "
                + "Add Sequence starts again after its maximum.");
        d.legend(40, 690);
        d.save(dir, "parity.png");
    }

    static void streaming(File dir) throws Exception {
        Diagrams d = new Diagrams(1600, 580);
        d.title("Streaming on Flink", "The same steps run on an unbounded stream when the target mode is streaming. "
                + "Steps that need the end of the data are refused or need a window.");
        d.box(30, 120, 250, 160, DATA, DATA_EDGE, "Kafka Consumer", "Topics, key, message, partition, offset, "
                + "timestamp. SASL/SSL. Offsets committed at checkpoints.");
        d.box(30, 310, 250, 120, DATA, DATA_EDGE, "Watched folder", "CSV Input on a directory: each new file is read "
                + "once.");
        d.box(340, 180, 290, 190, KTRA, KTRA_EDGE, "Row-by-row steps", "Filter, Select Values, Calculator, Value "
                + "Mapper, String Operations, Concat Fields, Switch / Case, ... stream unchanged.");
        d.box(690, 180, 290, 190, KTRA, KTRA_EDGE, "Group By with a window", "Tumbling window from --window or "
                + "NAME.ktra.json. Processing time, or event time from a field or the Kafka timestamp with a delay. "
                + "Adds window_start, window_end.");
        d.box(1040, 120, 250, 160, DATA, DATA_EDGE, "Kafka Producer", "At-least-once by default; exactly-once with "
                + "transactions (read_committed readers).");
        d.box(1040, 310, 250, 120, DATA, DATA_EDGE, "Text files", "New part files appear after each checkpoint.");
        d.box(1330, 150, 240, 200, NOTE, NOTE_EDGE, "Refused on a stream", "Sort Rows, Unique Rows, Group By "
                + "without a window, outer joins, Add Sequence, Table Input and Output, Insert/Update.",
                "Each with a message that says why.");
        d.arrow(null, 280, 200, 310, 200, 310, 250, 340, 250);
        d.arrow(null, 280, 370, 310, 370, 310, 300, 340, 300);
        d.arrow(null, 630, 275, 690, 275);
        d.arrow(null, 980, 240, 1010, 240, 1010, 200, 1040, 200);
        d.arrow(null, 980, 320, 1010, 320, 1010, 370, 1040, 370);
        d.text(30, 500, 15, MUTED, "Operations: ktra jobs, ktra stop JOB --savepoint true, restart from a savepoint; "
                + "tested with a TaskManager crash and recovery.");
        d.legend(30, 550);
        d.save(dir, "streaming.png");
    }

    public static void main(String[] args) throws Exception {
        System.setProperty("java.awt.headless", "true");
        File dir = new File(args.length > 0 ? args[0] : "docs/images");
        dir.mkdirs();
        architecture(dir);
        spoonRun(dir);
        parity(dir);
        streaming(dir);
        System.out.println("Wrote " + dir.getAbsolutePath());
    }
}
