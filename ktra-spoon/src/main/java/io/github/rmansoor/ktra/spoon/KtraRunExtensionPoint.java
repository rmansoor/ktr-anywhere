package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.ExecutionConfiguration;
import org.pentaho.di.core.exception.KettleException;
import org.pentaho.di.core.extension.ExtensionPoint;
import org.pentaho.di.core.extension.ExtensionPointInterface;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.job.JobMeta;
import org.pentaho.di.trans.TransExecutionConfiguration;
import org.pentaho.di.trans.TransMeta;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Runs a transformation on Databricks or Flink when the run configuration chosen in Spoon's Run dialog is a ktra
 * target.
 *
 * <p>Spoon calls this extension point in several places, and it acts on the arguments:
 * <ul>
 *   <li>a transformation run from Spoon (a {@link TransMeta}): start ktra, and switch off local, remote and clustered
 *       execution so Spoon runs nothing itself;</li>
 *   <li>saving a job entry that names a ktra target: log a warning and do nothing;</li>
 *   <li>anything else (a job, or a job entry while the job runs): fail. A run configuration that runs nothing would
 *       otherwise make the job entry report success without running anything.</li>
 * </ul>
 */
@ExtensionPoint(id = "KtraRunTarget", extensionPointId = "SpoonTransBeforeStart",
        description = "Runs a transformation on Databricks or Flink when a ktra target is the run configuration")
public class KtraRunExtensionPoint implements ExtensionPointInterface {

    /** Starts a ktra run. Replaceable in tests. */
    interface Launcher {
        void launch(TransMeta transMeta, Targets.Target target, Map<String, String> parameters,
                    LogChannelInterface log) throws KettleException;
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
                && args[2] instanceof JobMeta) {
            log.logError("ktra: the run configuration '" + name + "' is a ktra target. A job that runs this entry "
                    + "fails, because ktra targets run a transformation from Spoon's Run dialog only");
        } else {
            throw new KettleException("The run configuration '" + name + "' is a ktra target. It runs a "
                    + "transformation from Spoon's Run dialog. It cannot be used for a job, or in a job entry, yet");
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
