// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.parity;

import io.github.rmansoor.ktra.sql.SqlProgram;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/** Runs a {@link SqlProgram} on a local Spark session and reads the files it wrote. */
final class LocalSpark implements AutoCloseable {

    private final SparkSession spark;

    LocalSpark() {
        spark = SparkSession.builder()
                .master("local[2]")
                .appName("ktra-parity")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "2")
                .config("spark.driver.bindAddress", "127.0.0.1")
                .config("spark.driver.host", "127.0.0.1")
                .config("spark.sql.session.timeZone", "UTC")
                .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                .config("spark.sql.warehouse.dir", Path.of("target", "spark-warehouse").toAbsolutePath().toString())
                .getOrCreate();
    }

    void sql(String statement) {
        spark.sql(statement);
    }

    /** The rows of a query, each as its values joined with a bar. */
    List<String> rows(String query) {
        return spark.sql(query).collectAsList().stream()
                .map(r -> java.util.stream.IntStream.range(0, r.size()).mapToObj(i -> String.valueOf(r.get(i)))
                        .collect(java.util.stream.Collectors.joining("|")))
                .sorted().toList();
    }

    void run(SqlProgram program) {
        program.setup().forEach(spark::sql);
        program.statements().forEach(st -> spark.sql(st.sql()));
    }

    /** All lines of all part files in a directory, in file name order. */
    /** The lines of a file split at LF only, so a CR at the end of a line stays (Files.readAllLines drops it). */
    static List<String> rawLines(Path file) throws IOException {
        String text = Files.readString(file);
        List<String> lines = new ArrayList<>(List.of(text.split("\n", -1)));
        if (!lines.isEmpty() && lines.get(lines.size() - 1).isEmpty()) {
            lines.remove(lines.size() - 1);
        }
        return lines;
    }

    /** The lines of the part files of a directory, split at LF only. */
    static List<String> readRawLines(Path dir) throws IOException {
        List<Path> parts;
        try (Stream<Path> s = Files.list(dir)) {
            parts = s.filter(p -> p.getFileName().toString().startsWith("part-"))
                    .filter(p -> !p.getFileName().toString().endsWith(".crc"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString())).toList();
        }
        List<String> lines = new ArrayList<>();
        for (Path p : parts) {
            lines.addAll(rawLines(p));
        }
        return lines;
    }

    static List<String> readLines(Path dir) throws IOException {
        List<Path> parts;
        try (Stream<Path> s = Files.list(dir)) {
            parts = s.filter(p -> p.getFileName().toString().startsWith("part-"))
                    .filter(p -> !p.getFileName().toString().endsWith(".crc"))
                    .sorted(Comparator.comparing(p -> p.getFileName().toString())).toList();
        }
        List<String> lines = new ArrayList<>();
        for (Path p : parts) {
            lines.addAll(Files.readAllLines(p));
        }
        return lines;
    }

    @Override
    public void close() {
        spark.stop();
    }
}
