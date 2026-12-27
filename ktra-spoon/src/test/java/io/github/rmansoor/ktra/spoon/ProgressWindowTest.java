// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.spoon;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/** The parts of the progress window that need no screen. */
class ProgressWindowTest {

    @Test
    void theJobIdIsTakenFromTheLineKtraPrintsForAStreamingRun() {
        // The line as ktra prints it (Cli, after a streaming run was submitted).
        assertEquals("39909ec4667b97ece0b0aa538968958c", ProgressWindow.jobIdIn(
                "[Out] job 39909ec4667b97ece0b0aa538968958c is running. Stop it with: ktra stop "
                        + "39909ec4667b97ece0b0aa538968958c --gateway ..."));
        assertNull(ProgressWindow.jobIdIn("[Out] FINISHED"));
        assertNull(ProgressWindow.jobIdIn("[Out] job abc is running"));
    }

    @Test
    void theStopCommandUsesTheSavedTargetAndTheSavepointOnlyWhenAsked() {
        Path targets = Path.of("/home/u/.kettle/ktra-targets.json");
        assertEquals(List.of("stop", "j1", "--target-name", "Flink Local", "--targets", targets.toString()),
                ProgressWindow.stopArgs("j1", "Flink Local", targets, false));
        assertEquals(List.of("stop", "j1", "--target-name", "Flink Local", "--targets", targets.toString(),
                "--savepoint", "true"), ProgressWindow.stopArgs("j1", "Flink Local", targets, true));
    }
}
