// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pentaho.di.engine.configuration.impl.pentaho.DefaultRunConfiguration;
import org.pentaho.metastore.api.IMetaStore;
import org.pentaho.metastore.persist.MetaStoreFactory;
import org.pentaho.metastore.stores.xml.XmlMetaStore;
import org.pentaho.metastore.util.PentahoDefaults;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The entries the plugin writes are read by Spoon's own run configuration class, from the PDI 10.1 install. */
class PlaceholderSyncTest {

    private static MetaStoreFactory<DefaultRunConfiguration> spoons(IMetaStore ms) {
        return new MetaStoreFactory<>(DefaultRunConfiguration.class, ms, PentahoDefaults.NAMESPACE);
    }

    private static Map<String, Targets.Target> targets(String... names) {
        Map<String, Targets.Target> m = new java.util.TreeMap<>();
        for (String n : names) {
            m.put(n, new Targets.Target(n, n.startsWith("Flink") ? Targets.Kind.FLINK : Targets.Kind.DATABRICKS,
                    Map.of()));
        }
        return m;
    }

    @Test
    void spoonReadsTheEntriesAsRunConfigurationsThatRunNothingThemselves(@TempDir Path dir) throws Exception {
        IMetaStore ms = new XmlMetaStore(dir.toString());
        PlaceholderSync.Result r = PlaceholderSync.sync(ms, targets("Databricks prod", "Flink local"));
        assertEquals(List.of("Databricks prod", "Flink local"), r.created());

        DefaultRunConfiguration rc = spoons(ms).loadElement("Databricks prod");
        assertNotNull(rc, "Spoon's run configuration class reads the entry");
        assertEquals("Databricks prod", rc.getName());
        assertFalse(rc.isLocal());
        assertFalse(rc.isRemote());
        assertFalse(rc.isClustered());
        assertFalse(rc.isPentaho());
        assertTrue(rc.getDescription().startsWith("ktra target (Databricks)"), rc.getDescription());
        assertTrue(spoons(ms).getElementNames().containsAll(List.of("Databricks prod", "Flink local")));
        assertNull(PlaceholderSync.problemWith(ms, "Databricks prod"));

        // Running it again changes nothing.
        PlaceholderSync.Result again = PlaceholderSync.sync(ms, targets("Databricks prod", "Flink local"));
        assertTrue(again.created().isEmpty() && again.repaired().isEmpty() && again.removed().isEmpty());
    }

    @Test
    void entriesOfDeletedTargetsAreRemovedAndOtherRunConfigurationsAreLeftAlone(@TempDir Path dir) throws Exception {
        IMetaStore ms = new XmlMetaStore(dir.toString());
        DefaultRunConfiguration mine = new DefaultRunConfiguration();
        mine.setName("Pentaho server");
        mine.setRemote(true);
        mine.setLocal(false);
        mine.setServer("carte1");
        spoons(ms).saveElement(mine);

        PlaceholderSync.sync(ms, targets("Databricks prod", "Pentaho server"));
        PlaceholderSync.Result r = PlaceholderSync.sync(ms, targets());
        assertEquals(List.of("Databricks prod"), r.removed());
        DefaultRunConfiguration still = spoons(ms).loadElement("Pentaho server");
        assertNotNull(still, "a run configuration that is not a ktra target is never deleted");
        assertTrue(still.isRemote());
        assertEquals("carte1", still.getServer());

        PlaceholderSync.Result clash = PlaceholderSync.sync(ms, targets("Pentaho server"));
        assertEquals(List.of("Pentaho server"), clash.conflicts());
        assertTrue(spoons(ms).loadElement("Pentaho server").isRemote(), "a clash does not overwrite");
    }

    @Test
    void anEntryEditedInSpoonIsDetectedAndRepaired(@TempDir Path dir) throws Exception {
        IMetaStore ms = new XmlMetaStore(dir.toString());
        PlaceholderSync.sync(ms, targets("Databricks prod"));
        DefaultRunConfiguration edited = spoons(ms).loadElement("Databricks prod");
        edited.setLocal(true);
        spoons(ms).saveElement(edited);

        String problem = PlaceholderSync.problemWith(ms, "Databricks prod");
        assertNotNull(problem);
        assertTrue(problem.contains("changed in Spoon"), problem);

        PlaceholderSync.Result r = PlaceholderSync.sync(ms, targets("Databricks prod"));
        assertEquals(List.of("Databricks prod"), r.repaired());
        assertFalse(spoons(ms).loadElement("Databricks prod").isLocal());
        assertNull(PlaceholderSync.problemWith(ms, "Databricks prod"));
        assertNotNull(PlaceholderSync.problemWith(ms, "No such target"));
    }
}
