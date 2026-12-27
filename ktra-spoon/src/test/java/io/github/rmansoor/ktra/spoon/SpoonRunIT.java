// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pentaho.di.core.KettleEnvironment;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.extension.ExtensionPointHandler;
import org.pentaho.di.core.extension.ExtensionPointPluginType;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.plugins.PluginInterface;
import org.pentaho.di.core.plugins.PluginRegistry;
import org.pentaho.di.job.Job;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.ui.spoon.SpoonPluginType;

import java.lang.reflect.Field;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Loads the packaged plugin folder into a real PDI 10.1 environment, next to all of PDI's own plugins, and runs a
 * transformation the way Spoon's Run button does: through the SpoonTransBeforeStart extension point, where Spoon's own
 * run configuration handler runs as well, in an order Kettle chooses.
 *
 * <p>The run goes to Databricks when these are set: -Dktra.it.host, -Dktra.it.warehouse, -Dktra.it.tokenRef,
 * -Dktra.it.input (a volume folder with orders.csv), -Dktra.it.output. Without them it uses a Flink target where
 * nothing listens, and checks that the run starts and reports the failure.
 *
 * <p>Uses temporary folders for the metastore and the targets file. Kettle reads its license and settings from the
 * user's Kettle directory, as Spoon does.
 */
class SpoonRunIT {

    private static Path work;
    private static Path targets;
    private static String targetName;
    private static boolean databricks;
    private static final Map<String, String> PARAMS = new HashMap<>();
    /** A Flink gateway that accepts connections and never answers, so a run waits until it is stopped. */
    private static final String HANGING = "Flink hanging (ktra IT)";
    private static ServerSocket hangingGateway;
    private static final List<Socket> HELD = new ArrayList<>();

    @BeforeAll
    static void startKettle() throws Exception {
        work = Files.createTempDirectory("ktra-spoon-it");
        targets = work.resolve("targets.json");
        Path pluginDir = Path.of(System.getProperty("ktra.plugin.dir"));
        assertTrue(Files.isRegularFile(pluginDir.resolve("cli/ktra.bin")), "build the plugin folder first");
        System.setProperty("KETTLE_PLUGIN_BASE_FOLDERS",
                Path.of(System.getProperty("pdi.home"), "plugins") + "," + pluginDir.getParent());
        System.setProperty("PENTAHO_METASTORE_FOLDER", work.resolve("metastore").toString());
        System.setProperty("KTRA_TARGETS", targets.toString());
        System.setProperty("ktra.cli.jar", pluginDir.resolve("cli/ktra.bin").toString());

        databricks = System.getProperty("ktra.it.host") != null;
        List<String> add = new ArrayList<>();
        if (databricks) {
            targetName = "Databricks (ktra IT)";
            add.addAll(List.of("target", "add", targetName, "--kind", "databricks", "--host",
                    System.getProperty("ktra.it.host"), "--warehouse", System.getProperty("ktra.it.warehouse"),
                    "--token-ref", System.getProperty("ktra.it.tokenRef"), "--timeout-minutes", "10"));
            PARAMS.put("INPUT_DIR", System.getProperty("ktra.it.input"));
            PARAMS.put("OUTPUT_DIR", System.getProperty("ktra.it.output"));
        } else {
            targetName = "Flink nowhere (ktra IT)";
            add.addAll(List.of("target", "add", targetName, "--kind", "flink", "--gateway", "http://127.0.0.1:1"));
            PARAMS.put("OUTPUT_DIR", work.resolve("out").toString());
        }
        add.addAll(List.of("--targets", targets.toString()));
        KtraCommand.Output out = KtraCommand.runAndWait(add, java.time.Duration.ofSeconds(60));
        assertEquals(0, out.exitCode(), out.text());

        hangingGateway = new ServerSocket(0);
        Thread accept = new Thread(() -> {
            try {
                while (true) {
                    HELD.add(hangingGateway.accept());
                }
            } catch (Exception ignored) {
                // Closed at the end.
            }
        }, "hanging-gateway");
        accept.setDaemon(true);
        accept.start();
        out = KtraCommand.runAndWait(List.of("target", "add", HANGING, "--kind", "flink", "--gateway",
                "http://127.0.0.1:" + hangingGateway.getLocalPort(), "--targets", targets.toString()),
                java.time.Duration.ofSeconds(60));
        assertEquals(0, out.exitCode(), out.text());

        PluginRegistry.addPluginType(SpoonPluginType.getInstance());
        // Spoon plugins are only looked for in "plugins" under the folder Spoon starts in (data-integration). The
        // test starts elsewhere, so it adds the plugin folder, as Spoon itself adds plugins/repositories.
        SpoonPluginType.getInstance().getPluginFolders().add(
                new org.pentaho.di.core.plugins.PluginFolder(pluginDir.getParent().toString(), false, true));
        KettleEnvironment.init();
    }

    @AfterAll
    static void cleanUp() throws Exception {
        if (hangingGateway != null) {
            hangingGateway.close();
        }
        for (Socket held : HELD) {
            held.close();
        }
        if (work != null) {
            try (var s = Files.walk(work)) {
                s.sorted(java.util.Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
            }
        }
    }

    private static PluginInterface plugin(Class<? extends org.pentaho.di.core.plugins.PluginTypeInterface> type,
                                          String id) {
        return PluginRegistry.getInstance().getPlugins(type).stream().filter(p -> List.of(p.getIds()).contains(id))
                .findFirst().orElse(null);
    }

    @Test
    void pdiFindsThePluginInItsFolder() throws Exception {
        PluginInterface ep = plugin(ExtensionPointPluginType.class, "KtraRunTarget");
        assertNotNull(ep, "the extension point is registered from the plugin folder");
        assertTrue(ep.getPluginDirectory().toString().contains("ktra-spoon"), ep.getPluginDirectory().toString());
        assertNotNull(plugin(SpoonPluginType.class, "ktra"), "the Spoon plugin is registered");
        assertNotNull(plugin(ExtensionPointPluginType.class, "RunConfigurationRunExtensionPoint"),
                "Spoon's own run configuration handler is loaded as well");
        Class<?> loaded = PluginRegistry.getInstance().getClassLoader(ep)
                .loadClass("io.github.rmansoor.ktra.spoon.KtraRunExtensionPoint");
        assertTrue(loaded.getProtectionDomain().getCodeSource().getLocation().toString().contains("ktra-spoon"));
    }

    @Test
    void theRunButtonRunsTheTransformationWithKtraAndSpoonRunsNothingItself() throws Exception {
        PlaceholderSync.sync(PlaceholderSync.metaStore(), Targets.load(targets));
        assertEquals(null, PlaceholderSync.problemWith(PlaceholderSync.metaStore(), targetName),
                "the target is a run configuration that runs nothing itself");
        assertFalse(Files.exists(Path.of(System.getProperty("user.home"), ".pentaho", "metastore", "pentaho",
                "Default Run Configuration", targetName + ".xml")), "nothing is written to the user's metastore");

        Path ktr = Path.of(System.getProperty("ktra.examples")).resolve("orders/orders.ktr").toAbsolutePath();
        TransMeta transMeta = new TransMeta(ktr.toString());
        transMeta.setChanged(false);
        TransExecutionConfiguration config = new TransExecutionConfiguration();
        config.setRunConfiguration(targetName);
        config.setExecutingLocally(true);
        config.setParams(new HashMap<>(PARAMS));

        LogChannel log = new LogChannel("SpoonRunIT");
        ExtensionPointHandler.callExtensionPoint(log, "SpoonTransBeforeStart",
                new Object[] {config, transMeta, transMeta, null});

        assertFalse(config.isExecutingLocally(), "Spoon must not run it locally as well");
        assertFalse(config.isExecutingRemotely());
        assertFalse(config.isExecutingClustered());

        int exit = lastRun().get(15, TimeUnit.MINUTES);
        String text = KettleLogStore.getAppender().getBuffer().toString();
        if (databricks) {
            assertEquals(0, exit, text);
            assertTrue(text.contains("[Out] SUCCEEDED") && text.contains("[Rejected] SUCCEEDED"), text);
            assertTrue(text.contains("ktra: finished"), text);
        } else {
            assertEquals(1, exit, text);
            assertTrue(text.contains("Cannot connect to http://127.0.0.1:1"), text);
        }
    }

    /**
     * A job as Spoon saves it: START, then a Transformation entry with the run configuration, then one entry on the
     * success hop and one on the failure hop that write a line to the log.
     */
    private static Path job(String runConfiguration) throws Exception {
        Path ktr = Path.of(System.getProperty("ktra.examples")).resolve("orders/orders.ktr").toAbsolutePath();
        String xml = """
                <?xml version="1.0" encoding="UTF-8"?>
                <job>
                  <name>ktra-it</name>
                  <entries>
                    <entry><name>START</name><type>SPECIAL</type><start>Y</start><dummy>N</dummy><repeat>N</repeat>
                      <schedulerType>0</schedulerType><parallel>N</parallel><draw>Y</draw><nr>0</nr>
                      <xloc>50</xloc><yloc>50</yloc></entry>
                    <entry><name>orders</name><type>TRANS</type><specification_method>filename</specification_method>
                      <filename>KTR</filename><run_configuration>TARGET</run_configuration>
                      <wait_until_finished>Y</wait_until_finished><pass_all_parameters>Y</pass_all_parameters>
                      <parallel>N</parallel><draw>Y</draw><nr>0</nr><xloc>200</xloc><yloc>50</yloc></entry>
                    <entry><name>after success</name><type>WRITE_TO_LOG</type>
                      <logmessage>ktra IT: success hop</logmessage><loglevel>Basic</loglevel>
                      <logsubject>ktra IT</logsubject><parallel>N</parallel><draw>Y</draw><nr>0</nr>
                      <xloc>350</xloc><yloc>50</yloc></entry>
                    <entry><name>after failure</name><type>WRITE_TO_LOG</type>
                      <logmessage>ktra IT: failure hop</logmessage><loglevel>Basic</loglevel>
                      <logsubject>ktra IT</logsubject><parallel>N</parallel><draw>Y</draw><nr>0</nr>
                      <xloc>200</xloc><yloc>150</yloc></entry>
                  </entries>
                  <hops>
                    <hop><from>START</from><to>orders</to><from_nr>0</from_nr><to_nr>0</to_nr><enabled>Y</enabled>
                      <evaluation>Y</evaluation><unconditional>Y</unconditional></hop>
                    <hop><from>orders</from><to>after success</to><from_nr>0</from_nr><to_nr>0</to_nr>
                      <enabled>Y</enabled><evaluation>Y</evaluation><unconditional>N</unconditional></hop>
                    <hop><from>orders</from><to>after failure</to><from_nr>0</from_nr><to_nr>0</to_nr>
                      <enabled>Y</enabled><evaluation>N</evaluation><unconditional>N</unconditional></hop>
                  </hops>
                </job>
                """.replace("KTR", ktr.toString()).replace("TARGET", runConfiguration);
        Path f = Files.createTempFile(work, "ktra-it", ".kjb");
        Files.writeString(f, xml);
        return f;
    }

    private static Job startJob(String runConfiguration, Map<String, String> variables) throws Exception {
        JobMeta jobMeta = new JobMeta(job(runConfiguration).toString(), null);
        Job job = new Job(null, jobMeta);
        variables.forEach(job::setVariable);
        job.start();
        return job;
    }

    private static String log(Job job) {
        return KettleLogStore.getAppender().getBuffer(job.getLogChannelId(), true).toString();
    }

    @Test
    void aTransformationJobEntryRunsWithKtraAndTheJobFollowsTheResult() throws Exception {
        PlaceholderSync.sync(PlaceholderSync.metaStore(), Targets.load(targets));
        Job job = startJob(targetName, PARAMS);
        job.waitUntilFinished(TimeUnit.MINUTES.toMillis(15));
        String text = log(job);
        assertTrue(text.contains("ktra: running"), text);
        if (databricks) {
            assertEquals(0, job.getResult().getNrErrors(), text);
            assertTrue(text.contains("[Out] SUCCEEDED") && text.contains("[Rejected] SUCCEEDED"), text);
            assertTrue(text.contains("ktra IT: success hop"), text);
            assertFalse(text.contains("ktra IT: failure hop"), text);
        } else {
            assertTrue(text.contains("Cannot connect to http://127.0.0.1:1"), "the reason is in the job log: " + text);
            assertTrue(text.contains("failed (exit code 1)"), text);
            assertTrue(text.contains("ktra IT: failure hop"), text);
            assertFalse(text.contains("ktra IT: success hop"), text);
        }
    }

    @Test
    void stoppingTheJobStopsTheKtraRun() throws Exception {
        PlaceholderSync.sync(PlaceholderSync.metaStore(), Targets.load(targets));
        Job job = startJob(HANGING, Map.of("OUTPUT_DIR", work.resolve("out-hanging").toString()));
        long deadline = System.currentTimeMillis() + 120_000;
        while (HELD.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(200);
        }
        assertFalse(HELD.isEmpty(), "ktra connects to the gateway: " + log(job));
        Thread.sleep(1000);
        assertFalse(job.isFinished(), "the entry waits for the run");

        long stoppedAt = System.currentTimeMillis();
        job.stopAll();
        job.waitUntilFinished(TimeUnit.SECONDS.toMillis(90));
        assertFalse(job.isAlive(), "the job has ended: " + log(job));
        String text = log(job);
        assertTrue(text.contains("the job was stopped, stopping the run"), text);
        assertTrue(System.currentTimeMillis() - stoppedAt < 60_000, "stopped without waiting for a time-out");
        assertFalse(job.getJobEntryResults().stream().anyMatch(r -> "after success".equals(r.getJobEntryName())),
                "the stopped entry does not take the success hop: " + text);
    }

    /** The plugin's own copy of RunLauncher, loaded by PDI, holds the run that was started. */
    @SuppressWarnings("unchecked")
    private static CompletableFuture<Integer> lastRun() throws Exception {
        PluginInterface ep = plugin(ExtensionPointPluginType.class, "KtraRunTarget");
        Class<?> launcher = PluginRegistry.getInstance().getClassLoader(ep)
                .loadClass("io.github.rmansoor.ktra.spoon.RunLauncher");
        Field f = launcher.getDeclaredField("lastRun");
        f.setAccessible(true);
        return (CompletableFuture<Integer>) f.get(null);
    }
}
