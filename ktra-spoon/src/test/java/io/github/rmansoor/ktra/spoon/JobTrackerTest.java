// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pentaho.di.core.logging.KettleLogStore;
import org.pentaho.di.job.Job;
import org.pentaho.di.job.JobMeta;

import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A job entry finds its running job by the job's meta, with the real PDI 10.1 Job class. */
class JobTrackerTest {

    @BeforeAll
    static void logs() {
        KettleLogStore.init();
    }

    @Test
    void theStopFlagFollowsTheRunningJob() {
        JobMeta meta = new JobMeta();
        Job job = new Job(null, meta);
        new JobTracker().callExtensionPoint(null, job);

        assertSame(job, JobTracker.find(meta));
        BooleanSupplier stopped = JobTracker.stopFlag(meta);
        assertFalse(stopped.getAsBoolean());
        job.stopAll();
        assertTrue(stopped.getAsBoolean());
    }

    @Test
    void anotherJobOrAnUnknownJobIsNeverStopped() {
        JobMeta meta = new JobMeta();
        Job other = new Job(null, new JobMeta());
        JobTracker.add(other);
        other.stopAll();

        assertNull(JobTracker.find(meta));
        assertFalse(JobTracker.stopFlag(meta).getAsBoolean());
    }

    @Test
    void aFinishedJobIsDropped() {
        JobMeta meta = new JobMeta();
        Job job = new Job(null, meta);
        JobTracker.add(job);
        job.setFinished(true);
        assertNull(JobTracker.find(meta));
    }
}
