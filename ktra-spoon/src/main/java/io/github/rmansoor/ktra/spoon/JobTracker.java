// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.pentaho.di.core.extension.ExtensionPoint;
import org.pentaho.di.core.extension.ExtensionPointInterface;
import org.pentaho.di.core.logging.LogChannelInterface;
import org.pentaho.di.job.Job;
import org.pentaho.di.job.JobMeta;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;

/**
 * Remembers the jobs that are running, so that a job entry that runs ktra can see when its job is stopped. Kettle
 * passes the job entry only the job's {@link JobMeta}, not the {@link Job}, so the running job is found by its meta.
 * Works in Spoon and in Kitchen. Jobs are held weakly and dropped when they finish.
 */
@ExtensionPoint(id = "KtraJobTracker", extensionPointId = "JobStart",
        description = "Lets a ktra run in a job entry stop when the job is stopped")
public class JobTracker implements ExtensionPointInterface {

    private static final List<WeakReference<Job>> JOBS = new ArrayList<>();

    @Override
    public void callExtensionPoint(LogChannelInterface log, Object object) {
        if (object instanceof Job job) {
            add(job);
        }
    }

    static synchronized void add(Job job) {
        JOBS.removeIf(r -> r.get() == null || r.get().isFinished());
        JOBS.add(new WeakReference<>(job));
    }

    /** The running job with this meta, newest first, or null. */
    static synchronized Job find(JobMeta jobMeta) {
        for (int i = JOBS.size() - 1; i >= 0; i--) {
            Job job = JOBS.get(i).get();
            if (job != null && job.getJobMeta() == jobMeta && !job.isFinished()) {
                return job;
            }
        }
        return null;
    }

    /** True once the job with this meta is stopped. Always false when the job is not known. */
    static BooleanSupplier stopFlag(JobMeta jobMeta) {
        WeakReference<Job> ref = new WeakReference<>(find(jobMeta));
        return () -> {
            Job job = ref.get();
            return job != null && job.isStopped();
        };
    }
}
