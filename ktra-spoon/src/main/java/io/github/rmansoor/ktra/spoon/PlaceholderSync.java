// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.core.service.PluginServiceLoader;
import org.pentaho.di.ui.spoon.Spoon;
import org.pentaho.metastore.api.IMetaStore;
import org.pentaho.metastore.api.exceptions.MetaStoreException;
import org.pentaho.metastore.locator.api.MetastoreLocator;
import org.pentaho.metastore.persist.MetaStoreFactory;
import org.pentaho.metastore.util.PentahoDefaults;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Keeps one run configuration entry for every ktra target, and removes entries of targets that are gone. */
final class PlaceholderSync {

    /** Every entry this plugin writes has a description that starts with this. Others are never changed. */
    static final String MARKER = "ktra target";

    record Result(List<String> created, List<String> repaired, List<String> removed, List<String> conflicts) {
    }

    private PlaceholderSync() {
    }

    static MetaStoreFactory<Placeholder> factory(IMetaStore metaStore) {
        return new MetaStoreFactory<>(Placeholder.class, metaStore, PentahoDefaults.NAMESPACE);
    }

    static Result sync(IMetaStore metaStore, Map<String, Targets.Target> targets) throws MetaStoreException {
        MetaStoreFactory<Placeholder> f = factory(metaStore);
        Map<String, Placeholder> existing = new HashMap<>();
        for (Placeholder p : f.getElements()) {
            existing.put(p.getName(), p);
        }
        List<String> created = new ArrayList<>();
        List<String> repaired = new ArrayList<>();
        List<String> removed = new ArrayList<>();
        List<String> conflicts = new ArrayList<>();
        for (Targets.Target t : targets.values()) {
            Placeholder p = existing.get(t.name());
            Placeholder wanted = Placeholder.of(t.name(), t.label());
            if (p == null) {
                f.saveElement(wanted);
                created.add(t.name());
            } else if (!p.isOurs()) {
                conflicts.add(t.name());
            } else if (!p.runsNothingItself() || !wanted.getDescription().equals(p.getDescription())) {
                f.saveElement(wanted);
                repaired.add(t.name());
            }
        }
        for (Placeholder p : existing.values()) {
            if (p.isOurs() && !targets.containsKey(p.getName())) {
                f.deleteElement(p.getName());
                removed.add(p.getName());
            }
        }
        return new Result(created, repaired, removed, conflicts);
    }

    /**
     * Why the run configuration of a target cannot be used, or null when it can. It can be edited in Spoon's own run
     * configuration dialog, and then Spoon would run the transformation locally as well.
     */
    static String problemWith(IMetaStore metaStore, String name) throws MetaStoreException {
        Placeholder p = factory(metaStore).loadElement(name);
        if (p == null || !p.isOurs()) {
            return "There is no ktra run configuration named '" + name + "'. Open Tools > Databricks and Flink "
                    + "targets (ktra) and save the target again";
        }
        if (!p.runsNothingItself()) {
            return "The run configuration '" + name + "' was changed in Spoon's run configuration dialog, so Spoon "
                    + "would run the transformation itself too. Open Tools > Databricks and Flink targets (ktra) and "
                    + "save the target again";
        }
        return null;
    }

    /** The metastore Spoon reads run configurations from. */
    static IMetaStore metaStore() throws MetaStoreException {
        try {
            for (MetastoreLocator locator : PluginServiceLoader.loadServices(MetastoreLocator.class)) {
                IMetaStore m = locator.getMetastore();
                if (m != null) {
                    return m;
                }
            }
        } catch (Exception ignored) {
            // Fall back to Spoon's metastore.
        }
        Spoon spoon = Spoon.getInstance();
        if (spoon != null && spoon.getMetaStore() != null) {
            return spoon.getMetaStore();
        }
        throw new MetaStoreException("No metastore is available");
    }

    /** Syncs and logs the outcome. Used at Spoon start, where an error must not stop Spoon. */
    static void syncQuietly(LogChannelInterface log) {
        try {
            Result r = sync(metaStore(), Targets.load(Targets.file()));
            if (!r.created().isEmpty() || !r.removed().isEmpty() || !r.repaired().isEmpty()) {
                log.logBasic("ktra: run configurations added " + r.created() + ", updated " + r.repaired()
                        + ", removed " + r.removed());
            }
            for (String c : r.conflicts()) {
                log.logError("ktra: the target '" + c + "' has the name of a run configuration that is not a ktra "
                        + "target. Rename the target");
            }
        } catch (Exception e) {
            log.logError("ktra: cannot update the run configurations: " + e.getMessage());
        }
    }
}
