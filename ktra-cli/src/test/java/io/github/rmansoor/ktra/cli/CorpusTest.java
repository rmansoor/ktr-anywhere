// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CorpusTest {

    private static final Path EXAMPLES = Path.of("..", "examples").toAbsolutePath().normalize();

    private static Corpus.FileResult result(String name, String... blockers) {
        return new Corpus.FileResult(Path.of(name), Set.of(blockers), Set.of(), 3);
    }

    @Test
    void sameReasonWithDifferentNamesIsOneBlocker() {
        assertEquals(Corpus.key("Field 'amount': 'Null if' and 'Default' are not supported"),
                Corpus.key("Field 'price_2': 'Null if' and 'Default' are not supported"));
        assertEquals("step type ScriptValueMod", Corpus.key("Step type 'ScriptValueMod' is not supported yet"));
        assertEquals(Corpus.key("The step runs in 4 copies. Kettle runs"), Corpus.key("The step runs in 8 copies. Kettle runs"));
    }

    @Test
    void anExampleCompilesAndAnUnsupportedStepBlocks(@TempDir Path dir) throws IOException {
        Files.copy(EXAMPLES.resolve("lines/lines.ktr"), dir.resolve("ok.ktr"));
        Files.writeString(dir.resolve("script.ktr"), "<transformation><info><name>s</name></info><step><name>Js</name>"
                + "<type>ScriptValueMod</type></step></transformation>");
        Corpus.FileResult ok = Corpus.analyze(dir.resolve("ok.ktr"));
        assertTrue(ok.clean(), ok.blockers() + " " + ok.setup());
        Corpus.FileResult script = Corpus.analyze(dir.resolve("script.ktr"));
        assertFalse(script.runnableAfterSetup());
        assertTrue(script.blockers().contains("step type ScriptValueMod"), script.blockers().toString());
    }

    @Test
    void aPathVariableWithNoValueIsSetupAndNotABlocker(@TempDir Path dir) throws IOException {
        String xml = Files.readString(EXAMPLES.resolve("lines/lines.ktr")).replace("${INPUT_DIR}/lines.csv",
                "${NO_SUCH_DIR}/lines.csv");
        Files.writeString(dir.resolve("setup.ktr"), xml);
        Corpus.FileResult r = Corpus.analyze(dir.resolve("setup.ktr"));
        assertTrue(r.blockers().isEmpty(), r.blockers().toString());
        assertEquals(1, r.setup().size());
        assertTrue(r.runnableAfterSetup());
        assertFalse(r.clean());
    }

    @Test
    void greedyRemovesWhatUnlocksMostFilesAndSkipsWhatCanNeverBeRemoved() {
        List<Corpus.FileResult> files = List.of(result("a", "x"), result("b", "x"), result("c", "y", "z"),
                result("d", "y"), result("e", "js", "x"), result("f"));
        // f runs already. x unlocks a and b (2). Then y unlocks d (1). Then z unlocks c (1). e has "js": never.
        List<Corpus.Pick> picks = Corpus.greedy(files, Pattern.compile("js"), 5);
        assertEquals(List.of("x", "y", "z"), picks.stream().map(Corpus.Pick::blocker).toList());
        assertEquals(List.of(2, 1, 1), picks.stream().map(Corpus.Pick::unlocked).toList());
        assertEquals(List.of(3, 4, 5), picks.stream().map(Corpus.Pick::totalRunnable).toList());
        // Without the exclusion e is unlocked too, once x and js are gone.
        List<Corpus.Pick> all = Corpus.greedy(files, null, 6);
        assertEquals(6, all.get(all.size() - 1).totalRunnable());
    }

    @Test
    void theCommandPrintsTheScoreAndWritesOneLinePerFile(@TempDir Path dir) throws IOException {
        Files.copy(EXAMPLES.resolve("lines/lines.ktr"), dir.resolve("ok.ktr"));
        Files.writeString(dir.resolve("script.ktr"), "<transformation><info><name>s</name></info><step><name>Js</name>"
                + "<type>ScriptValueMod</type></step></transformation>");
        ByteArrayOutputStream o = new ByteArrayOutputStream();
        ByteArrayOutputStream e = new ByteArrayOutputStream();
        int code = new Cli(new PrintStream(o, true, StandardCharsets.UTF_8), new PrintStream(e, true,
                StandardCharsets.UTF_8)).run(new String[] {"corpus", dir.toString(), "--tsv", dir.resolve("r.tsv")
                .toString(), "--cannot", "Script"});
        String out = o.toString(StandardCharsets.UTF_8);
        assertEquals(0, code, e.toString(StandardCharsets.UTF_8));
        assertTrue(out.contains("2 transformations") && out.contains("step type ScriptValueMod"), out);
        List<String> lines = Files.readAllLines(dir.resolve("r.tsv"));
        assertEquals(3, lines.size());
        assertTrue(lines.stream().anyMatch(l -> l.contains("ok.ktr") && l.contains("compiles")), lines.toString());
        assertTrue(lines.stream().anyMatch(l -> l.contains("script.ktr") && l.contains("blocked")), lines.toString());
    }
}
