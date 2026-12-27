// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.eclipse.swt.widgets.Display;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.ui.spoon.Spoon;

import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Starts {@code ktra run FILE --target-name NAME} in its own process and shows its output. Parameter values go through
 * a temporary file that only the user can read, so they do not show in the process list. The file is deleted when the
 * run ends.
 */
final class RunLauncher implements KtraRunExtensionPoint.Launcher {

    /** Where the output goes, and what happens when the run ends. */
    interface Monitor {
        void line(String line);

        void finished(int exitCode);

        /** Called when the run starts, with a way to stop it. */
        void started(Process process);
    }

    /** The last run, for tests: completes with the exit code. */
    static volatile CompletableFuture<Integer> lastRun = CompletableFuture.completedFuture(0);

    @Override
    public void launch(TransMeta transMeta, Targets.Target target, Map<String, String> parameters,
                       LogChannelInterface log) throws KettleException {
        Path paramsFile = writeParameters(parameters);
        Process process;
        try {
            process = KtraCommand.start(runArgs(transMeta, target, paramsFile));
        } catch (KettleException e) {
            delete(paramsFile);
            throw e;
        }
        String title = "ktra: " + transMeta.getName() + " on " + target.name();
        Monitor monitor = monitorFor(title, log, target.name());
        monitor.started(process);
        monitor.line("Running " + transMeta.getFilename() + " on " + target.label() + " target '" + target.name()
                + "'");
        CompletableFuture<Integer> done = new CompletableFuture<>();
        lastRun = done;
        Thread t = new Thread(() -> {
            KtraCommand.readLines(process.getInputStream(), monitor::line);
            int exit;
            try {
                exit = process.waitFor();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                exit = -1;
            }
            delete(paramsFile);
            monitor.finished(exit);
            done.complete(exit);
        }, "ktra-run");
        t.setDaemon(true);
        t.start();
    }

    /** How long a stopped run may take to cancel its remote statement before it is killed. */
    static final long STOP_GRACE_MILLIS = 60_000;

    @Override
    public int runAndWait(TransMeta transMeta, Targets.Target target, Map<String, String> parameters,
                          LogChannelInterface log, BooleanSupplier stopRequested) throws KettleException {
        Path paramsFile = writeParameters(parameters);
        Process process;
        try {
            process = KtraCommand.start(runArgs(transMeta, target, paramsFile));
        } catch (KettleException e) {
            delete(paramsFile);
            throw e;
        }
        // If the JVM ends first (Kitchen is stopped), the run must not go on without anyone watching it.
        Thread onExit = new Thread(process::destroy, "ktra-stop-on-exit");
        Runtime.getRuntime().addShutdownHook(onExit);
        Thread reader = new Thread(() -> KtraCommand.readLines(process.getInputStream(),
                line -> log.logBasic("ktra: " + line)), "ktra-output");
        reader.setDaemon(true);
        reader.start();
        try {
            long stoppingSince = 0;
            while (!process.waitFor(500, TimeUnit.MILLISECONDS)) {
                if (stoppingSince == 0 && stopRequested.getAsBoolean()) {
                    log.logBasic("ktra: the job was stopped, stopping the run");
                    process.destroy(); // ktra cancels the remote statement or job when it gets this signal
                    stoppingSince = System.currentTimeMillis();
                } else if (stoppingSince != 0 && System.currentTimeMillis() - stoppingSince > STOP_GRACE_MILLIS) {
                    process.destroyForcibly();
                }
            }
            reader.join(2000);
            return process.exitValue();
        } catch (InterruptedException e) {
            process.destroy();
            Thread.currentThread().interrupt();
            throw new KettleException("Interrupted while ktra was running");
        } finally {
            delete(paramsFile);
            try {
                Runtime.getRuntime().removeShutdownHook(onExit);
            } catch (IllegalStateException ignored) {
                // The JVM is shutting down; the hook runs.
            }
        }
    }

    private static List<String> runArgs(TransMeta transMeta, Targets.Target target, Path paramsFile) {
        return List.of("run", transMeta.getFilename(), "--target-name", target.name(),
                "--targets", Targets.file().toString(), "--params-file", paramsFile.toString());
    }

    private static Monitor monitorFor(String title, LogChannelInterface log, String targetName) {
        Spoon spoon = Spoon.getInstance();
        Display display = spoon == null ? null : spoon.getDisplay();
        if (display != null && !display.isDisposed() && Display.getCurrent() == display) {
            return ProgressWindow.open(display, title, log, targetName);
        }
        return new Monitor() {
            @Override
            public void line(String line) {
                log.logBasic("ktra: " + line);
            }

            @Override
            public void finished(int exitCode) {
                if (exitCode == 0) {
                    log.logBasic("ktra: finished");
                } else {
                    log.logError("ktra: failed (exit code " + exitCode + ")");
                }
            }

            @Override
            public void started(Process process) {
                // Nothing to show.
            }
        };
    }

    static Path writeParameters(Map<String, String> parameters) throws KettleException {
        try {
            Path f = Files.createTempFile("ktra-params", ".properties");
            try {
                Files.setPosixFilePermissions(f, PosixFilePermissions.fromString("rw-------"));
            } catch (UnsupportedOperationException ignored) {
                // Not a POSIX file system: the temporary folder is private to the user on Windows.
            }
            Properties p = new Properties();
            p.putAll(parameters);
            try (Writer out = Files.newBufferedWriter(f, StandardCharsets.UTF_8)) {
                p.store(out, null);
            }
            return f;
        } catch (IOException e) {
            throw new KettleException("Cannot write the parameters for ktra: " + e.getMessage(), e);
        }
    }

    private static void delete(Path f) {
        try {
            Files.deleteIfExists(f);
        } catch (IOException ignored) {
            // The temporary folder is cleaned up by the system.
        }
    }
}
