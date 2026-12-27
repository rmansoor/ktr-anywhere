// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.core.Const;
import org.pentaho.di.core.exception.KettleException;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.Writer;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

/**
 * Starts the ktra command line, which is in the plugin folder ({@code cli/ktra.bin}). It needs Java 21. When Spoon runs
 * on an older Java, the Java 21 folder comes from {@code KTRA_JAVA_HOME} or from the plugin settings file.
 */
final class KtraCommand {

    static final String SETTINGS_FILE = "ktra-spoon.properties";
    static final String JAVA_HOME_KEY = "java.home";

    record Output(int exitCode, String text) {
    }

    private KtraCommand() {
    }

    static Path settingsFile() {
        return Path.of(Const.getKettleDirectory(), SETTINGS_FILE);
    }

    static Properties settings() {
        Properties p = new Properties();
        Path f = settingsFile();
        if (Files.exists(f)) {
            try (Reader in = Files.newBufferedReader(f, StandardCharsets.UTF_8)) {
                p.load(in);
            } catch (IOException ignored) {
                // An unreadable settings file means no settings.
            }
        }
        return p;
    }

    static void saveJavaHome(String javaHome) throws IOException {
        Properties p = settings();
        if (javaHome == null || javaHome.isBlank()) {
            p.remove(JAVA_HOME_KEY);
        } else {
            p.setProperty(JAVA_HOME_KEY, javaHome.strip());
        }
        Files.createDirectories(settingsFile().getParent());
        try (Writer out = Files.newBufferedWriter(settingsFile(), StandardCharsets.UTF_8)) {
            p.store(out, "ktra Spoon plugin");
        }
    }

    /** True when Spoon's own Java can run ktra. */
    static boolean spoonJavaIsEnough() {
        return Runtime.version().feature() >= 21;
    }

    static Path cliJar() throws KettleException {
        String override = System.getProperty("ktra.cli.jar");
        if (override != null && !override.isBlank()) {
            return Path.of(override);
        }
        try {
            Path pluginJar = Path.of(KtraCommand.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            Path cli = pluginJar.getParent().resolve("cli").resolve("ktra.bin");
            if (!Files.isRegularFile(cli)) {
                throw new KettleException("The ktra command line is missing: " + cli + ". Install the plugin folder "
                        + "again");
            }
            return cli;
        } catch (URISyntaxException e) {
            throw new KettleException("Cannot find the plugin folder", e);
        }
    }

    static Path java() throws KettleException {
        String exe = System.getProperty("os.name", "").toLowerCase(Locale.ROOT).contains("win") ? "java.exe" : "java";
        if (spoonJavaIsEnough()) {
            return Path.of(System.getProperty("java.home"), "bin", exe);
        }
        String home = System.getenv("KTRA_JAVA_HOME");
        if (home == null || home.isBlank()) {
            home = settings().getProperty(JAVA_HOME_KEY);
        }
        if (home == null || home.isBlank()) {
            throw new KettleException("ktra needs Java 21, and Spoon runs on Java " + Runtime.version().feature()
                    + ". Set the Java 21 folder in Tools > Databricks and Flink targets (ktra), or set KTRA_JAVA_HOME");
        }
        Path java = Path.of(home, "bin", exe);
        if (!Files.isExecutable(java)) {
            throw new KettleException("There is no Java at " + java + ". Check the Java 21 folder in Tools > "
                    + "Databricks and Flink targets (ktra)");
        }
        return java;
    }

    /** The command that starts ktra with these arguments. */
    static List<String> command(List<String> args) throws KettleException {
        List<String> cmd = new ArrayList<>();
        cmd.add(java().toString());
        cmd.add("-jar");
        cmd.add(cliJar().toString());
        cmd.addAll(args);
        return cmd;
    }

    static Process start(List<String> args) throws KettleException {
        try {
            return new ProcessBuilder(command(args)).redirectErrorStream(true).start();
        } catch (IOException e) {
            throw new KettleException("Cannot start ktra: " + e.getMessage(), e);
        }
    }

    /** Runs ktra and waits. For the short target commands of the settings dialog. */
    static Output runAndWait(List<String> args, Duration timeout) throws KettleException {
        Process p = start(args);
        StringBuilder sb = new StringBuilder();
        Thread reader = new Thread(() -> readLines(p.getInputStream(), line -> {
            synchronized (sb) {
                sb.append(line).append('\n');
            }
        }), "ktra-output");
        reader.start();
        try {
            if (!p.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS)) {
                p.destroy();
                throw new KettleException("ktra did not answer within " + timeout.toSeconds() + " seconds");
            }
            reader.join(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            p.destroy();
            throw new KettleException("Interrupted");
        }
        synchronized (sb) {
            return new Output(p.exitValue(), sb.toString().strip());
        }
    }

    interface LineSink {
        void line(String line);
    }

    static void readLines(InputStream in, LineSink sink) {
        try (BufferedReader r = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
            String line;
            while ((line = r.readLine()) != null) {
                sink.line(line);
            }
        } catch (IOException ignored) {
            // The process has ended.
        }
    }
}
