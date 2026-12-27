// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.job.JobExecutionConfiguration;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Every caller of SpoonTransBeforeStart, with the real PDI 10.1 classes. */
class KtraRunExtensionPointTest {

    private static final Targets.Target TARGET = new Targets.Target("Databricks prod", Targets.Kind.DATABRICKS,
            Map.of());

    private final List<String> launched = new ArrayList<>();
    private final Map<String, String> launchedParams = new HashMap<>();
    private String problem;
    private int exitCode;
    private final AtomicBoolean jobStopped = new AtomicBoolean();
    private BooleanSupplier stopSeenByRun;
    private KtraRunExtensionPoint.Launcher savedLauncher;
    private KtraRunExtensionPoint.Lookup savedLookup;
    private KtraRunExtensionPoint.Jobs savedJobs;
    private final LogChannelInterface log = new LogChannel("test");

    @BeforeAll
    static void logs() {
        KettleLogStore.init();
    }

    @BeforeEach
    void fakes() {
        savedLauncher = KtraRunExtensionPoint.launcher;
        savedLookup = KtraRunExtensionPoint.lookup;
        savedJobs = KtraRunExtensionPoint.jobs;
        KtraRunExtensionPoint.launcher = new KtraRunExtensionPoint.Launcher() {
            @Override
            public void launch(TransMeta meta, Targets.Target target, Map<String, String> params,
                               LogChannelInterface l) {
                launched.add(meta.getFilename() + " on " + target.name());
                launchedParams.putAll(params);
            }

            @Override
            public int runAndWait(TransMeta meta, Targets.Target target, Map<String, String> params,
                                  LogChannelInterface l, BooleanSupplier stopRequested) {
                launched.add("waited for " + meta.getFilename() + " on " + target.name());
                launchedParams.putAll(params);
                stopSeenByRun = stopRequested;
                return exitCode;
            }
        };
        KtraRunExtensionPoint.jobs = jobMeta -> jobStopped::get;
        KtraRunExtensionPoint.lookup = new KtraRunExtensionPoint.Lookup() {
            @Override
            public Targets.Target find(String name, LogChannelInterface l) {
                return TARGET.name().equals(name) ? TARGET : null;
            }

            @Override
            public String problemWith(String name) {
                return problem;
            }
        };
    }

    @AfterEach
    void restore() {
        KtraRunExtensionPoint.launcher = savedLauncher;
        KtraRunExtensionPoint.lookup = savedLookup;
        KtraRunExtensionPoint.jobs = savedJobs;
    }

    private static TransMeta savedTrans() {
        TransMeta tm = new TransMeta();
        tm.setFilename("/work/orders.ktr");
        tm.setChanged(false);
        return tm;
    }

    private static TransExecutionConfiguration transConfig(String runConfiguration) {
        TransExecutionConfiguration c = new TransExecutionConfiguration();
        c.setRunConfiguration(runConfiguration);
        c.setExecutingLocally(true);
        return c;
    }

    private void call(Object... args) throws KettleException {
        new KtraRunExtensionPoint().callExtensionPoint(log, args);
    }

    @Test
    void aTransformationRunFromSpoonStartsKtraAndSpoonRunsNothingItself() throws Exception {
        TransExecutionConfiguration c = transConfig("Databricks prod");
        Map<String, String> params = new HashMap<>();
        params.put("INPUT_DIR", "/Volumes/c/s/v/in");
        params.put("EMPTY", "");
        c.setParams(params);
        Map<String, String> vars = new HashMap<>();
        vars.put("Internal.Entry.Current.Directory", "/elsewhere");
        vars.put("REGION", "eu");
        vars.put("INPUT_DIR", "/from/variable");
        c.setVariables(vars);

        call(c, savedTrans(), savedTrans(), null);

        assertEquals(List.of("/work/orders.ktr on Databricks prod"), launched);
        assertFalse(c.isExecutingLocally());
        assertFalse(c.isExecutingRemotely());
        assertFalse(c.isExecutingClustered());
        assertEquals(Map.of("INPUT_DIR", "/Volumes/c/s/v/in", "REGION", "eu"), launchedParams,
                "a parameter wins over a variable; empty values and Kettle's internal variables are left out");
    }

    @Test
    void anUnsavedOrUnnamedTransformationIsRefused() {
        TransMeta changed = savedTrans();
        changed.setChanged(true);
        KettleException e = assertThrows(KettleException.class,
                () -> call(transConfig("Databricks prod"), changed, changed, null));
        assertTrue(e.getMessage().contains("Save the transformation first"), e.getMessage());

        TransMeta unnamed = new TransMeta();
        unnamed.setChanged(false);
        KettleException e2 = assertThrows(KettleException.class,
                () -> call(transConfig("Databricks prod"), unnamed, unnamed, null));
        assertTrue(e2.getMessage().contains(".ktr file"), e2.getMessage());
        assertTrue(launched.isEmpty());
    }

    @Test
    void anEntryChangedInSpoonIsRefusedBeforeAnythingRuns() {
        problem = "changed in Spoon";
        TransExecutionConfiguration c = transConfig("Databricks prod");
        assertThrows(KettleException.class, () -> call(c, savedTrans(), savedTrans(), null));
        assertTrue(launched.isEmpty());
        assertTrue(c.isExecutingLocally(), "nothing is switched off when the run is refused");
    }

    @Test
    void savingAJobEntryDialogDoesNothing() throws Exception {
        JobMeta job = new JobMeta();
        call(transConfig("Databricks prod"), job, job, null);
        assertTrue(launched.isEmpty());
    }

    /** A transformation as a job entry loads it: from the file, with the entry's parameter values set. */
    private static TransMeta entryTrans() throws Exception {
        TransMeta tm = savedTrans();
        tm.addParameterDefinition("INPUT_DIR", "/default/in", "");
        tm.addParameterDefinition("OUTPUT_DIR", "/default/out", "");
        tm.addParameterDefinition("UNSET", "", "");
        tm.setParameterValue("OUTPUT_DIR", "/Volumes/c/s/v/out");
        tm.activateParameters();
        tm.setVariable("Internal.Entry.Current.Directory", "/work");
        return tm;
    }

    @Test
    void aTransformationJobEntryRunsKtraAndWaitsForIt() throws Exception {
        TransExecutionConfiguration c = transConfig("Databricks prod");

        call(c, new JobMeta(), entryTrans(), null);

        assertEquals(List.of("waited for /work/orders.ktr on Databricks prod"), launched);
        assertEquals(Map.of("INPUT_DIR", "/default/in", "OUTPUT_DIR", "/Volumes/c/s/v/out"), launchedParams,
                "the entry's values and the defaults; empty values are left out");
        assertFalse(c.isExecutingLocally(), "with all three off, the entry reports the result of the ktra run");
        assertFalse(c.isExecutingRemotely());
        assertFalse(c.isExecutingClustered());
    }

    @Test
    void aFailedRunFailsTheJobEntry() {
        exitCode = 2;
        KettleException e = assertThrows(KettleException.class,
                () -> call(transConfig("Databricks prod"), new JobMeta(), entryTrans(), null));
        assertTrue(e.getMessage().contains("failed (exit code 2)"), e.getMessage());
    }

    @Test
    void stoppingTheJobStopsTheRunAndFailsTheEntry() {
        exitCode = 143;
        jobStopped.set(true);
        KettleException e = assertThrows(KettleException.class,
                () -> call(transConfig("Databricks prod"), new JobMeta(), entryTrans(), null));
        assertTrue(e.getMessage().contains("the job was stopped"), e.getMessage());
        assertTrue(stopSeenByRun.getAsBoolean(), "the run sees the job's stop flag");
    }

    @Test
    void aJobEntryIsCheckedBeforeAnythingRuns() {
        problem = "changed in Spoon";
        assertThrows(KettleException.class,
                () -> call(transConfig("Databricks prod"), new JobMeta(), entryTrans(), null));
        problem = null;
        TransMeta unnamed = new TransMeta();
        KettleException e = assertThrows(KettleException.class,
                () -> call(transConfig("Databricks prod"), new JobMeta(), unnamed, null));
        assertTrue(e.getMessage().contains(".ktr file"), e.getMessage());
        assertTrue(launched.isEmpty());
    }

    @Test
    void aWholeJobOrAJobEntryWithAKtraTargetFails() {
        JobMeta job = new JobMeta();
        JobExecutionConfiguration jc = new JobExecutionConfiguration();
        jc.setRunConfiguration("Databricks prod");
        KettleException e = assertThrows(KettleException.class, () -> call(jc, job, job, null),
                "a job run from Spoon, or a Job entry, with a ktra target");
        assertTrue(e.getMessage().contains("cannot run a whole job"), e.getMessage());
        assertTrue(launched.isEmpty());
    }

    @Test
    void anyOtherRunConfigurationIsLeftAlone() throws Exception {
        TransExecutionConfiguration c = transConfig("Pentaho local");
        call(c, savedTrans(), savedTrans(), null);
        assertTrue(launched.isEmpty());
        assertTrue(c.isExecutingLocally());
        call(transConfig(null), savedTrans(), savedTrans(), null);
        call((Object) "not an array");
        assertTrue(launched.isEmpty());
    }
}
