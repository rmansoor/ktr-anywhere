// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.ExecutionConfiguration;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.extension.ExtensionPoint;
import org.pentaho.di.core.extension.ExtensionPointInterface;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * Runs a transformation on Databricks or Flink when the run configuration chosen in Spoon's Run dialog is a ktra
 * target.
 *
 * <p>Spoon calls this extension point in several places, and it acts on the arguments:
 * <ul>
 *   <li>a transformation run from Spoon (a {@link TransMeta}): start ktra, and switch off local, remote and clustered
 *       execution so Spoon runs nothing itself;</li>
 *   <li>a Transformation job entry while its job runs (the job's {@link JobMeta} and a {@link TransMeta}): run ktra
 *       and wait. A failed run throws, so the entry fails and the job follows its failure hop. Stopping the job stops
 *       the run;</li>
 *   <li>saving a job entry that names a ktra target: log a message and do nothing;</li>
 *   <li>anything else (a whole job, or a Job entry): fail. A run configuration that runs nothing would otherwise
 *       make the entry report success without running anything.</li>
 * </ul>
 */
@ExtensionPoint(id = "KtraRunTarget", extensionPointId = "SpoonTransBeforeStart",
        description = "Runs a transformation on Databricks or Flink when a ktra target is the run configuration")
public class KtraRunExtensionPoint implements ExtensionPointInterface {

    /** Starts a ktra run. Replaceable in tests. */
    interface Launcher {
        void launch(TransMeta transMeta, Targets.Target target, Map<String, String> parameters,
                    LogChannelInterface log) throws KettleException;

        /**
         * Runs and waits, with the output in the log. Stops the run when {@code stopRequested} becomes true.
         *
         * @return the exit code of ktra
         */
        int runAndWait(TransMeta transMeta, Targets.Target target, Map<String, String> parameters,
                       LogChannelInterface log, BooleanSupplier stopRequested) throws KettleException;
    }

    /** Finds a target and checks its run configuration entry. Replaceable in tests. */
    interface Lookup {
        Targets.Target find(String name, LogChannelInterface log);

        /** Why the entry cannot be used, or null. */
        String problemWith(String name);
    }

    static volatile Launcher launcher = new RunLauncher();

    static volatile Lookup lookup = new Lookup() {
        @Override
        public Targets.Target find(String name, LogChannelInterface log) {
            try {
                return Targets.load(Targets.file()).get(name);
            } catch (Exception e) {
                log.logError("ktra: cannot read the targets file " + Targets.file() + ": " + e.getMessage());
                return null;
            }
        }

        @Override
        public String problemWith(String name) {
            try {
                return PlaceholderSync.problemWith(PlaceholderSync.metaStore(), name);
            } catch (Exception e) {
                return null;
            }
        }
    };

    @Override
    public void callExtensionPoint(LogChannelInterface log, Object object) throws KettleException {
        if (!(object instanceof Object[]) || ((Object[]) object).length < 3) {
            return;
        }
        Object[] args = (Object[]) object;
        if (!(args[0] instanceof ExecutionConfiguration)) {
            return;
        }
        String name = ((ExecutionConfiguration) args[0]).getRunConfiguration();
        if (name == null || name.isBlank()) {
            return;
        }
        Targets.Target target = lookup.find(name, log);
        if (target == null) {
            return;
        }
        if (args[0] instanceof TransExecutionConfiguration && args[1] instanceof TransMeta) {
            runFromSpoon((TransExecutionConfiguration) args[0], (TransMeta) args[1], target, log);
        } else if (args[0] instanceof TransExecutionConfiguration && args[1] instanceof JobMeta
                && args[2] instanceof TransMeta) {
            runInJob((TransExecutionConfiguration) args[0], (JobMeta) args[1], (TransMeta) args[2], target, log);
        } else if (args[0] instanceof TransExecutionConfiguration && args[1] instanceof JobMeta
                && args[2] instanceof JobMeta) {
            log.logBasic("ktra: the run configuration '" + name + "' is a ktra target. When the job runs, this "
                    + "entry runs the transformation with ktra and waits for it");
        } else {
            throw new KettleException("The run configuration '" + name + "' is a ktra target. It runs a "
                    + "transformation, from Spoon's Run dialog or from a Transformation job entry. It cannot run a "
                    + "whole job or a Job entry");
        }
    }

    private static void runFromSpoon(TransExecutionConfiguration config, TransMeta transMeta,
                                     Targets.Target target, LogChannelInterface log) throws KettleException {
        String file = transMeta.getFilename();
        if (file == null || file.isBlank() || transMeta.getRepository() != null) {
            throw new KettleException("ktra runs a transformation file. Save the transformation as a .ktr file "
                    + "first. Repositories are not supported");
        }
        if (transMeta.hasChanged()) {
            throw new KettleException("Save the transformation first. ktra runs the saved file, not the open "
                    + "editor");
        }
        String problem = lookup.problemWith(target.name());
        if (problem != null) {
            throw new KettleException(problem);
        }
        config.setExecutingLocally(false);
        config.setExecutingRemotely(false);
        config.setExecutingClustered(false);
        launcher.launch(transMeta, target, parameters(config), log);
    }

    private static void runInJob(TransExecutionConfiguration config, JobMeta jobMeta, TransMeta transMeta,
                                 Targets.Target target, LogChannelInterface log) throws KettleException {
        String file = transMeta.getFilename();
        if (file == null || file.isBlank()) {
            throw new KettleException("ktra runs a transformation file. The job entry must name a .ktr file. "
                    + "Repositories are not supported");
        }
        String problem = lookup.problemWith(target.name());
        if (problem != null) {
            throw new KettleException(problem);
        }
        config.setExecutingLocally(false);
        config.setExecutingRemotely(false);
        config.setExecutingClustered(false);
        BooleanSupplier stopped = jobs.stopFlag(jobMeta);
        log.logBasic("ktra: running " + file + " on " + target.label() + " target '" + target.name() + "'");
        int exit = launcher.runAndWait(transMeta, target, parameters(transMeta), log, stopped);
        if (stopped.getAsBoolean()) {
            throw new KettleException("ktra: the job was stopped, so the run on target '" + target.name()
                    + "' was stopped");
        }
        if (exit != 0) {
            throw new KettleException("ktra: the run on target '" + target.name() + "' failed (exit code " + exit
                    + "). The reason is in the log above");
        }
        log.logBasic("ktra: finished");
    }

    /** Finds the stop flag of a running job. Replaceable in tests. */
    interface Jobs {
        BooleanSupplier stopFlag(JobMeta jobMeta);
    }

    static volatile Jobs jobs = JobTracker::stopFlag;

    /**
     * The values a job entry gives the transformation: its parameters, after the job entry has set them, and the
     * variables the transformation uses. Empty values and Kettle's internal variables are left out, as for a run from
     * the Run dialog.
     */
    static Map<String, String> parameters(TransMeta transMeta) {
        Set<String> names = new LinkedHashSet<>(Arrays.asList(transMeta.listParameters()));
        names.addAll(transMeta.getUsedVariables());
        Map<String, String> out = new LinkedHashMap<>();
        for (String n : names) {
            if (n == null || n.startsWith("Internal.")) {
                continue;
            }
            String v = transMeta.getVariable(n);
            if (v != null && !v.isEmpty()) {
                out.put(n, v);
            }
        }
        return out;
    }

    /**
     * The values of the Run dialog. An empty value means "use the default", so it is not passed on. Kettle's internal
     * variables are left out: ktra sets the ones it needs from the file location.
     */
    static Map<String, String> parameters(TransExecutionConfiguration config) {
        Map<String, String> out = new LinkedHashMap<>();
        if (config.getVariables() != null) {
            config.getVariables().forEach((k, v) -> {
                if (k != null && !k.startsWith("Internal.") && v != null && !v.isEmpty()) {
                    out.put(k, v);
                }
            });
        }
        if (config.getParams() != null) {
            config.getParams().forEach((k, v) -> {
                if (k != null && v != null && !v.isEmpty()) {
                    out.put(k, v);
                }
            });
        }
        return out;
    }
}
