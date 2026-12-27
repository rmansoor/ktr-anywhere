// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.ir;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.annotation.JsonInclude;

/** The versioned JSON form of a plan. */
public final class PlanJson {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .enable(SerializationFeature.INDENT_OUTPUT)
            .setSerializationInclusion(JsonInclude.Include.NON_NULL)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);

    private PlanJson() {
    }

    public static String toJson(Plan plan) {
        try {
            return MAPPER.writeValueAsString(plan);
        } catch (JsonProcessingException e) {
            throw new PlanException("Cannot write plan: " + e.getOriginalMessage());
        }
    }

    public static Plan fromJson(String json) {
        try {
            Plan plan = MAPPER.readValue(json, Plan.class);
            plan.validate();
            return plan;
        } catch (JsonProcessingException e) {
            throw new PlanException("Cannot read plan: " + e.getOriginalMessage());
        }
    }
}
