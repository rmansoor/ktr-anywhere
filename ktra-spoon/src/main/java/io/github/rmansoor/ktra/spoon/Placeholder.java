// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.metastore.persist.MetaStoreAttribute;
import org.pentaho.metastore.persist.MetaStoreElementType;

/**
 * A run configuration entry for a ktra target, stored where Spoon keeps its own ("Default Run Configuration" in the
 * pentaho namespace of the metastore). It has the same attributes as Spoon's default run configuration, with local,
 * remote and clustered execution all off. That is how the target shows in Spoon's Run dialog, and why Spoon runs
 * nothing itself when it is chosen: the ktra extension point does the run.
 */
@MetaStoreElementType(name = "Default Run Configuration", description = "Defines a default run configuration")
public class Placeholder {

    @MetaStoreAttribute
    private boolean local = false;

    @MetaStoreAttribute
    private boolean remote = false;

    @MetaStoreAttribute
    private boolean clustered = false;

    @MetaStoreAttribute
    private boolean pentaho = false;

    @MetaStoreAttribute
    private String server;

    @MetaStoreAttribute
    private boolean sendResources = false;

    @MetaStoreAttribute
    private boolean logRemoteExecutionLocally = false;

    @MetaStoreAttribute
    private boolean showTransformations = false;

    @MetaStoreAttribute
    private String name;

    @MetaStoreAttribute
    private String description;

    @MetaStoreAttribute
    private boolean readOnly;

    public Placeholder() {
    }

    static Placeholder of(String name, String kindLabel) {
        Placeholder p = new Placeholder();
        p.name = name;
        p.description = PlaceholderSync.MARKER + " (" + kindLabel + "). Edit it in Tools > Databricks and Flink "
                + "targets (ktra)";
        return p;
    }

    boolean runsNothingItself() {
        return !local && !remote && !clustered && !pentaho;
    }

    boolean isOurs() {
        return description != null && description.startsWith(PlaceholderSync.MARKER);
    }

    public boolean isLocal() {
        return local;
    }

    public void setLocal(boolean local) {
        this.local = local;
    }

    public boolean isRemote() {
        return remote;
    }

    public void setRemote(boolean remote) {
        this.remote = remote;
    }

    public boolean isClustered() {
        return clustered;
    }

    public void setClustered(boolean clustered) {
        this.clustered = clustered;
    }

    public boolean isPentaho() {
        return pentaho;
    }

    public void setPentaho(boolean pentaho) {
        this.pentaho = pentaho;
    }

    public String getServer() {
        return server;
    }

    public void setServer(String server) {
        this.server = server;
    }

    public boolean isSendResources() {
        return sendResources;
    }

    public void setSendResources(boolean sendResources) {
        this.sendResources = sendResources;
    }

    public boolean isLogRemoteExecutionLocally() {
        return logRemoteExecutionLocally;
    }

    public void setLogRemoteExecutionLocally(boolean logRemoteExecutionLocally) {
        this.logRemoteExecutionLocally = logRemoteExecutionLocally;
    }

    public boolean isShowTransformations() {
        return showTransformations;
    }

    public void setShowTransformations(boolean showTransformations) {
        this.showTransformations = showTransformations;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public boolean isReadOnly() {
        return readOnly;
    }

    public void setReadOnly(boolean readOnly) {
        this.readOnly = readOnly;
    }
}
