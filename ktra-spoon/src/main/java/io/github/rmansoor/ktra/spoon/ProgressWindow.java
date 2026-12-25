package io.github.rmansoor.ktra.spoon;

import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.pentaho.di.core.logging.LogChannelInterface;

/**
 * A window with the output of a ktra run, and a Stop button. Closing the window does not stop the run: its output then
 * goes to the Spoon log. Stopping ends the ktra process, which cancels the statement or job that is running.
 */
final class ProgressWindow implements RunLauncher.Monitor {

    private final Display display;
    private final LogChannelInterface log;
    private Shell shell;
    private Text text;
    private Label status;
    private Button stop;
    private volatile Process process;

    private ProgressWindow(Display display, LogChannelInterface log) {
        this.display = display;
        this.log = log;
    }

    /** Opens the window. Call on the SWT thread. */
    static ProgressWindow open(Display display, String title, LogChannelInterface log) {
        ProgressWindow w = new ProgressWindow(display, log);
        w.create(title);
        return w;
    }

    private void create(String title) {
        shell = new Shell(display, SWT.SHELL_TRIM);
        shell.setText(title);
        shell.setLayout(new GridLayout(3, false));
        text = new Text(shell, SWT.MULTI | SWT.READ_ONLY | SWT.V_SCROLL | SWT.H_SCROLL | SWT.BORDER);
        GridData textData = new GridData(SWT.FILL, SWT.FILL, true, true, 3, 1);
        textData.widthHint = 760;
        textData.heightHint = 360;
        text.setLayoutData(textData);
        status = new Label(shell, SWT.NONE);
        status.setText("Running");
        status.setLayoutData(new GridData(SWT.FILL, SWT.CENTER, true, false));
        stop = new Button(shell, SWT.PUSH);
        stop.setText("Stop");
        stop.addListener(SWT.Selection, e -> stopRun());
        Button close = new Button(shell, SWT.PUSH);
        close.setText("Close");
        close.addListener(SWT.Selection, e -> shell.dispose());
        shell.pack();
        shell.open();
    }

    private void stopRun() {
        Process p = process;
        if (p != null && p.isAlive()) {
            p.destroy();
            line("Stop requested. ktra cancels what is running on the cluster before it ends");
        }
    }

    private void onUi(Runnable r) {
        if (!display.isDisposed()) {
            display.asyncExec(() -> {
                if (shell != null && !shell.isDisposed()) {
                    r.run();
                }
            });
        }
    }

    @Override
    public void started(Process process) {
        this.process = process;
    }

    @Override
    public void line(String line) {
        log.logBasic("ktra: " + line);
        onUi(() -> text.append(line + "\n"));
    }

    @Override
    public void finished(int exitCode) {
        if (exitCode == 0) {
            log.logBasic("ktra: finished");
        } else {
            log.logError("ktra: failed (exit code " + exitCode + ")");
        }
        onUi(() -> {
            status.setText(exitCode == 0 ? "Finished" : "Failed (exit code " + exitCode + ")");
            stop.setEnabled(false);
            status.getParent().layout();
        });
    }
}
