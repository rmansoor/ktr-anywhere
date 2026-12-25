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
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;
import org.pentaho.di.ui.spoon.SpoonPluginType;

import java.lang.reflect.Field;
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

        PluginRegistry.addPluginType(SpoonPluginType.getInstance());
        // Spoon plugins are only looked for in "plugins" under the folder Spoon starts in (data-integration). The
        // test starts elsewhere, so it adds the plugin folder, as Spoon itself adds plugins/repositories.
        SpoonPluginType.getInstance().getPluginFolders().add(
                new org.pentaho.di.core.plugins.PluginFolder(pluginDir.getParent().toString(), false, true));
        KettleEnvironment.init();
    }

    @AfterAll
    static void cleanUp() throws Exception {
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
        PlaceholderSync.Result sync = PlaceholderSync.sync(PlaceholderSync.metaStore(), Targets.load(targets));
        assertEquals(List.of(targetName), sync.created());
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

    @Test
    void aJobEntryWithTheTargetFailsThroughTheRealHandler() throws Exception {
        PlaceholderSync.sync(PlaceholderSync.metaStore(), Targets.load(targets));
        TransMeta transMeta = new TransMeta(Path.of(System.getProperty("ktra.examples"))
                .resolve("orders/orders.ktr").toAbsolutePath().toString());
        TransExecutionConfiguration config = new TransExecutionConfiguration();
        config.setRunConfiguration(targetName);
        KettleException e = assertThrows(KettleException.class, () -> ExtensionPointHandler.callExtensionPoint(
                new LogChannel("SpoonRunIT"), "SpoonTransBeforeStart",
                new Object[] {config, new JobMeta(), transMeta, null}));
        assertTrue(e.getMessage().contains("cannot be used for a job"), e.getMessage());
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
