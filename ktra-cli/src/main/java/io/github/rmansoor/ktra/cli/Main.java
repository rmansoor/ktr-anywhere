// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.cli;

public final class Main {

    private Main() {
    }

    public static void main(String[] args) {
        System.exit(new Cli(System.out, System.err).run(args));
    }
}
