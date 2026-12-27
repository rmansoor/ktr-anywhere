// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

/** A plan is malformed, or a backend cannot lower it. */
public class PlanException extends RuntimeException {
    public PlanException(String message) {
        super(message);
    }
}
