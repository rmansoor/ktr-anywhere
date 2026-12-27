// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.ui.spoon.Spoon;
import org.pentaho.ui.xul.impl.AbstractXulEventHandler;

/** The handler of the menu item. Its name, "ktra", is what the XUL command refers to. */
public class KtraMenuHandler extends AbstractXulEventHandler {

    @Override
    public String getName() {
        return "ktra";
    }

    public void openTargets() {
        Spoon spoon = Spoon.getInstance();
        new TargetsDialog(spoon.getShell()).open();
    }
}
