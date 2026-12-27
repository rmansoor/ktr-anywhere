// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.eclipse.swt.SWT;
import org.eclipse.swt.layout.GridData;
import org.eclipse.swt.layout.GridLayout;
import org.eclipse.swt.widgets.Button;
import org.eclipse.swt.widgets.Display;
import org.eclipse.swt.widgets.Label;
import org.eclipse.swt.widgets.Shell;
import org.eclipse.swt.widgets.Text;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannelInterface;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A window with the output of a ktra run, and a Stop button. Closing the window does not stop the run: its output then
 * goes to the Spoon log. Stopping ends the ktra process, which cancels the statement or job that is running.
 *
 * <p>A streaming run on Flink ends as soon as the job is submitted, and the job goes on running on the cluster. The
 * window then offers "Stop Flink job", which runs {@code ktra stop JOBID --target-name NAME}, optionally with a
 * savepoint so that the job can be started again from where it was.
 */
final class ProgressWindow implements RunLauncher.Monitor {

    private final Display display;
    private final LogChannelInterface log;
    private Shell shell;
    private Text text;
    private Label status;
    private Button stop;
    private Button stopJob;
    private Button savepoint;
    private volatile Process process;
    private volatile String jobId;
    private final String targetName;

    private ProgressWindow(Display display, LogChannelInterface log, String targetName) {
        this.display = display;
        this.log = log;
        this.targetName = targetName;
    }

    /** The line ktra prints when a streaming job runs on after the command ends. */
    private static final Pattern JOB_RUNNING = Pattern.compile("\\bjob ([0-9a-f]{32}) is running");

    /** The Flink job id in a line of ktra output, or null. */
    static String jobIdIn(String line) {
        Matcher m = JOB_RUNNING.matcher(line);
        return m.find() ? m.group(1) : null;
    }

    /** The arguments of the ktra command that stops a Flink job of a saved target. */
    static List<String> stopArgs(String jobId, String targetName, Path targetsFile, boolean withSavepoint) {
        List<String> args = new ArrayList<>(List.of("stop", jobId, "--target-name", targetName, "--targets",
                targetsFile.toString()));
        if (withSavepoint) {
            args.add("--savepoint");
            args.add("true");
        }
        return args;
    }

    /** Opens the window. Call on the SWT thread. */
    static ProgressWindow open(Display display, String title, LogChannelInterface log, String targetName) {
        ProgressWindow w = new ProgressWindow(display, log, targetName);
        w.create(title);
        return w;
    }

    private void create(String title) {
        shell = new Shell(display, SWT.SHELL_TRIM);
        shell.setText(title);
        shell.setLayout(new GridLayout(5, false));
        text = new Text(shell, SWT.MULTI | SWT.READ_ONLY | SWT.V_SCROLL | SWT.H_SCROLL | SWT.BORDER);
        GridData textData = new GridData(SWT.FILL, SWT.FILL, true, true, 5, 1);
        textData.widthHint = 760;
        textData.heightHint = 360;
        text.setLayoutData(textData);
        status = new Label(shell, SWT.NONE);
        status.setText("Running");
        status.setLayoutData(new GridData(SWT.FILL, SWT.CENTER, true, false));
        savepoint = new Button(shell, SWT.CHECK);
        savepoint.setText("with savepoint");
        savepoint.setToolTipText("Take a savepoint when stopping, so the job can be started again from it. "
                + "Needs a savepoint folder in the Flink configuration.");
        savepoint.setEnabled(false);
        stopJob = new Button(shell, SWT.PUSH);
        stopJob.setText("Stop Flink job");
        stopJob.setEnabled(false);
        stopJob.addListener(SWT.Selection, e -> stopFlinkJob());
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

    /** Stops the Flink job that keeps running after a streaming run was submitted. */
    private void stopFlinkJob() {
        String id = jobId;
        if (id == null) {
            return;
        }
        boolean withSavepoint = savepoint.getSelection();
        stopJob.setEnabled(false);
        savepoint.setEnabled(false);
        line("Stopping the Flink job " + id + (withSavepoint ? " with a savepoint" : "") + " ...");
        Thread t = new Thread(() -> {
            try {
                KtraCommand.Output out = KtraCommand.runAndWait(
                        stopArgs(id, targetName, Targets.file(), withSavepoint), Duration.ofMinutes(5));
                for (String l : out.text().split("\n")) {
                    if (!l.isBlank()) {
                        line(l);
                    }
                }
                if (out.exitCode() == 0) {
                    line("The Flink job " + id + " was asked to stop. See the job's state with: ktra jobs "
                            + "--target-name " + targetName);
                    onUi(() -> status.setText("The Flink job was stopped"));
                } else {
                    line("Stopping failed (exit code " + out.exitCode() + "). The job is still running");
                    onUi(() -> {
                        stopJob.setEnabled(true);
                        savepoint.setEnabled(true);
                    });
                }
            } catch (KettleException e) {
                line("Cannot stop the job: " + e.getMessage());
                onUi(() -> {
                    stopJob.setEnabled(true);
                    savepoint.setEnabled(true);
                });
            }
        }, "ktra-stop-job");
        t.setDaemon(true);
        t.start();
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
        String id = jobIdIn(line);
        if (id != null) {
            jobId = id;
        }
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
            boolean jobKeepsRunning = exitCode == 0 && jobId != null;
            status.setText(jobKeepsRunning ? "Submitted. The Flink job keeps running on the cluster"
                    : exitCode == 0 ? "Finished" : "Failed (exit code " + exitCode + ")");
            stop.setEnabled(false);
            stopJob.setEnabled(jobKeepsRunning);
            savepoint.setEnabled(jobKeepsRunning);
            status.getParent().layout();
        });
    }
}
