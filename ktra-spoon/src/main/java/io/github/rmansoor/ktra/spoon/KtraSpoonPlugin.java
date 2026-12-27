// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.core.logging.LogChannel;
import org.pentaho.di.ui.spoon.SpoonLifecycleListener;
import org.pentaho.di.ui.spoon.SpoonPerspective;
import org.pentaho.di.ui.spoon.SpoonPlugin;
import org.pentaho.di.ui.spoon.SpoonPluginCategories;
import org.pentaho.di.ui.spoon.SpoonPluginInterface;
import org.pentaho.ui.xul.XulDomContainer;
import org.pentaho.ui.xul.XulException;

/** Adds Tools > Databricks and Flink targets (ktra), and keeps the run configurations in step with the targets. */
@SpoonPlugin(id = "ktra", image = "", name = "ktra", description = "Run transformations on Databricks and Flink")
@SpoonPluginCategories({"spoon"})
public class KtraSpoonPlugin implements SpoonPluginInterface {

    @Override
    public void applyToContainer(String category, XulDomContainer container) throws XulException {
        container.registerClassLoader(getClass().getClassLoader());
        if ("spoon".equals(category)) {
            container.loadOverlay("io/github/rmansoor/ktra/spoon/spoon_overlay.xul");
            container.addEventHandler(new KtraMenuHandler());
        }
    }

    @Override
    public SpoonLifecycleListener getLifecycleListener() {
        return event -> {
            if (event == SpoonLifecycleListener.SpoonLifeCycleEvent.STARTUP) {
                PlaceholderSync.syncQuietly(new LogChannel("ktra"));
            }
        };
    }

    @Override
    public SpoonPerspective getPerspective() {
        return null;
    }
}
