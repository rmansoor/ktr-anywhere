// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Combo;
import org.eclipse.swt.widgets.Composite;
import org.eclipse.swt.widgets.Control;
import org.eclipse.swt.widgets.Group;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.List;
import org.eclipse.swt.widgets.MessageBox;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.pentaho.di.core.logging.LogChannel;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Lists, adds, changes and deletes ktra targets. Saving runs {@code ktra target add}, so a target is checked by the
 * same code that runs it. A credential is never typed here: the dialog asks where it is (env:NAME or file:/path).
 */
final class TargetsDialog {

    private static final String[][] DATABRICKS_FIELDS = {
        {"host", "Workspace URL", "https://dbc-....cloud.databricks.com"},
        {"warehouse", "SQL warehouse ID", ""},
        {"token-ref", "Token location", "env:NAME or file:/path"},
        {"client-id", "Service principal ID", "for OAuth, instead of a token"},
        {"secret-ref", "Client secret location", "env:NAME or file:/path"},
    };
    private static final String[][] FLINK_FIELDS = {
        {"gateway", "SQL Gateway URL", "https://flink-gateway:8083"},
        {"gateway-token-ref", "Gateway token location", "only behind a proxy that needs one"},
        {"parallelism", "Parallelism", ""},
        {"checkpoint-interval", "Checkpoint interval", "streaming, such as 30 s"},
        {"monitor-interval", "Folder scan interval", "streaming, such as 10 s"},
        {"rollover-interval", "File rollover interval", "streaming, such as 1 min"},
    };

    private final Shell parent;
    private Shell shell;
    private List list;
    private Text name;
    private Combo kind;
    private Group databricks;
    private Group flink;
    private Combo mode;
    private Button insecureHttp;
    private Text timeout;
    private Text javaHome;
    private Label status;
    private final Map<String, Text> fields = new LinkedHashMap<>();
    private String editing;

    TargetsDialog(Shell parent) {
        this.parent = parent;
    }

    void open() {
        shell = new Shell(parent, SWT.DIALOG_TRIM | SWT.APPLICATION_MODAL | SWT.RESIZE);
        shell.setText("Databricks and Flink targets (ktra)");
        shell.setLayout(new GridLayout(2, false));

        Composite left = new Composite(shell, SWT.NONE);
        left.setLayout(new GridLayout(2, true));
        left.setLayoutData(new GridData(SWT.FILL, SWT.FILL, false, true));
        list = new List(left, SWT.BORDER | SWT.SINGLE | SWT.V_SCROLL);
        GridData listData = new GridData(SWT.FILL, SWT.FILL, true, true, 2, 1);
        listData.widthHint = 200;
        listData.heightHint = 300;
        list.setLayoutData(listData);
        list.addListener(SWT.Selection, e -> select());
        button(left, "New", this::clear);
        button(left, "Delete", this::delete);

        Composite right = new Composite(shell, SWT.NONE);
        right.setLayout(new GridLayout(2, false));
        right.setLayoutData(new GridData(SWT.FILL, SWT.FILL, true, true));
        name = labelled(right, "Name", "shown in the Run dialog");
        new Label(right, SWT.NONE).setText("Kind");
        kind = new Combo(right, SWT.READ_ONLY);
        kind.setItems("Databricks", "Flink");
        kind.select(0);
        kind.addListener(SWT.Selection, e -> showKind());

        databricks = group(right, "Databricks", DATABRICKS_FIELDS);
        flink = group(right, "Flink", FLINK_FIELDS);
        new Label(flink, SWT.NONE).setText("Mode");
        mode = new Combo(flink, SWT.READ_ONLY);
        mode.setItems("batch", "streaming");
        mode.select(0);
        new Label(flink, SWT.NONE);
        insecureHttp = new Button(flink, SWT.CHECK);
        insecureHttp.setText("Accept a plain http gateway on another machine");

        timeout = labelled(right, "Timeout (minutes)", "60 when empty");
        if (!KtraCommand.spoonJavaIsEnough()) {
            javaHome = labelled(right, "Java 21 folder", "Spoon runs on Java " + Runtime.version().feature()
                    + ". ktra needs Java 21");
            String saved = KtraCommand.settings().getProperty(KtraCommand.JAVA_HOME_KEY);
            if (saved != null) {
                javaHome.setText(saved);
            }
        }

        status = new Label(shell, SWT.WRAP);
        status.setLayoutData(new GridData(SWT.FILL, SWT.CENTER, true, false, 2, 1));
        Composite buttons = new Composite(shell, SWT.NONE);
        buttons.setLayout(new GridLayout(2, true));
        buttons.setLayoutData(new GridData(SWT.END, SWT.CENTER, true, false, 2, 1));
        button(buttons, "Save", this::save);
        button(buttons, "Close", () -> shell.dispose());

        showKind();
        reload(null);
        shell.pack();
        shell.open();
        while (!shell.isDisposed()) {
            if (!shell.getDisplay().readAndDispatch()) {
                shell.getDisplay().sleep();
            }
        }
    }

    private static void button(Composite parent, String text, Runnable action) {
        Button b = new Button(parent, SWT.PUSH);
        b.setText(text);
        b.setLayoutData(new GridData(SWT.FILL, SWT.CENTER, true, false));
        b.addListener(SWT.Selection, e -> action.run());
    }

    private static Text labelled(Composite parent, String label, String hint) {
        new Label(parent, SWT.NONE).setText(label);
        Text t = new Text(parent, SWT.BORDER);
        t.setMessage(hint);
        GridData d = new GridData(SWT.FILL, SWT.CENTER, true, false);
        d.widthHint = 360;
        t.setLayoutData(d);
        return t;
    }

    private Group group(Composite parent, String title, String[][] spec) {
        Group g = new Group(parent, SWT.NONE);
        g.setText(title);
        g.setLayout(new GridLayout(2, false));
        g.setLayoutData(new GridData(SWT.FILL, SWT.TOP, true, false, 2, 1));
        for (String[] f : spec) {
            fields.put(f[0], labelled(g, f[1], f[2]));
        }
        return g;
    }

    private boolean isFlink() {
        return kind.getSelectionIndex() == 1;
    }

    private void showKind() {
        show(databricks, !isFlink());
        show(flink, isFlink());
        shell.layout(true, true);
        shell.pack();
    }

    private static void show(Control c, boolean visible) {
        c.setVisible(visible);
        ((GridData) c.getLayoutData()).exclude = !visible;
    }

    private void reload(String selectName) {
        list.removeAll();
        try {
            for (String n : Targets.load(Targets.file()).keySet()) {
                list.add(n);
            }
        } catch (Exception e) {
            status.setText("Cannot read " + Targets.file() + ": " + e.getMessage());
        }
        if (selectName != null) {
            int i = list.indexOf(selectName);
            if (i >= 0) {
                list.select(i);
                select();
            }
        }
    }

    private void clear() {
        editing = null;
        list.deselectAll();
        name.setText("");
        fields.values().forEach(t -> t.setText(""));
        timeout.setText("");
        mode.select(0);
        insecureHttp.setSelection(false);
        status.setText("");
    }

    private void select() {
        int i = list.getSelectionIndex();
        if (i < 0) {
            return;
        }
        try {
            Targets.Target t = Targets.load(Targets.file()).get(list.getItem(i));
            if (t == null) {
                return;
            }
            clear();
            editing = t.name();
            list.select(i);
            name.setText(t.name());
            kind.select(t.kind() == Targets.Kind.FLINK ? 1 : 0);
            fields.forEach((k, text) -> text.setText(t.options().getOrDefault(k, "")));
            timeout.setText(t.options().getOrDefault("timeout-minutes", ""));
            mode.select("streaming".equals(t.options().get("mode")) ? 1 : 0);
            insecureHttp.setSelection("true".equals(t.options().get("allow-insecure-http")));
            showKind();
        } catch (Exception e) {
            status.setText(e.getMessage());
        }
    }

    /**
     * The options of the target being edited that this dialog does not show, such as Kafka secret references saved
     * with {@code ktra target add ... --secret NAME=REF}, so that saving here keeps them.
     */
    private java.util.List<String> hiddenOptions(Targets.Kind newKind) throws Exception {
        java.util.List<String> out = new ArrayList<>();
        Targets.Target old = editing == null ? null : Targets.load(Targets.file()).get(editing);
        if (old == null || old.kind() != newKind) {
            return out;
        }
        java.util.Set<String> shown = new java.util.HashSet<>(java.util.List.of("mode", "allow-insecure-http",
                "timeout-minutes"));
        for (String[] f : newKind == Targets.Kind.FLINK ? FLINK_FIELDS : DATABRICKS_FIELDS) {
            shown.add(f[0]);
        }
        old.options().forEach((k, v) -> {
            if (k.startsWith("secret.")) {
                out.add("--secret");
                out.add(k.substring("secret.".length()) + "=" + v);
            } else if (!shown.contains(k)) {
                out.add("--" + k);
                out.add(v);
            }
        });
        return out;
    }

    private void save() {
        String n = name.getText().strip();
        java.util.List<String> args = new ArrayList<>(java.util.List.of("target", "add", n, "--kind",
                isFlink() ? "flink" : "databricks", "--replace", "true", "--targets", Targets.file().toString()));
        String[][] spec = isFlink() ? FLINK_FIELDS : DATABRICKS_FIELDS;
        for (String[] f : spec) {
            String v = fields.get(f[0]).getText().strip();
            if (!v.isEmpty()) {
                args.add("--" + f[0]);
                args.add(v);
            }
        }
        if (isFlink()) {
            if (mode.getSelectionIndex() == 1) {
                args.add("--mode");
                args.add("streaming");
            }
            if (insecureHttp.getSelection()) {
                args.add("--allow-insecure-http");
                args.add("true");
            }
        }
        if (!timeout.getText().isBlank()) {
            args.add("--timeout-minutes");
            args.add(timeout.getText().strip());
        }
        try {
            args.addAll(hiddenOptions(isFlink() ? Targets.Kind.FLINK : Targets.Kind.DATABRICKS));
        } catch (Exception e) {
            error(e.getMessage());
            return;
        }
        try {
            if (javaHome != null) {
                KtraCommand.saveJavaHome(javaHome.getText());
            }
            KtraCommand.Output out = KtraCommand.runAndWait(args, Duration.ofSeconds(60));
            if (out.exitCode() != 0) {
                error(out.text());
                return;
            }
            if (editing != null && !editing.equals(n)) {
                KtraCommand.runAndWait(java.util.List.of("target", "remove", editing, "--targets",
                        Targets.file().toString()), Duration.ofSeconds(60));
            }
            syncAndReport();
            reload(n);
            status.setText("Saved. Choose '" + n + "' as the run configuration in the Run dialog");
        } catch (Exception e) {
            error(e.getMessage());
        }
    }

    private void delete() {
        if (editing == null) {
            return;
        }
        MessageBox ask = new MessageBox(shell, SWT.ICON_QUESTION | SWT.YES | SWT.NO);
        ask.setText("Delete target");
        ask.setMessage("Delete the target '" + editing + "' and its run configuration?");
        if (ask.open() != SWT.YES) {
            return;
        }
        try {
            KtraCommand.Output out = KtraCommand.runAndWait(java.util.List.of("target", "remove", editing,
                    "--targets", Targets.file().toString()), Duration.ofSeconds(60));
            if (out.exitCode() != 0) {
                error(out.text());
                return;
            }
            syncAndReport();
            clear();
            reload(null);
            status.setText("Deleted");
        } catch (Exception e) {
            error(e.getMessage());
        }
    }

    private void syncAndReport() throws Exception {
        PlaceholderSync.Result r = PlaceholderSync.sync(PlaceholderSync.metaStore(), Targets.load(Targets.file()));
        if (!r.conflicts().isEmpty()) {
            error("These target names are already used by run configurations that are not ktra targets: "
                    + r.conflicts() + ". Rename the targets");
        }
        new LogChannel("ktra").logBasic("ktra: run configurations added " + r.created() + ", updated "
                + r.repaired() + ", removed " + r.removed());
    }

    private void error(String message) {
        MessageBox box = new MessageBox(shell, SWT.ICON_ERROR | SWT.OK);
        box.setText("ktra");
        box.setMessage(message == null || message.isBlank() ? "Failed" : message);
        box.open();
    }
}
