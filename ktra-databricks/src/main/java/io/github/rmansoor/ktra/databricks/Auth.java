// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.databricks;

import io.github.rmansoor.ktra.secret.Secret;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;

/** Supplies the bearer token for Databricks calls. */
public interface Auth {

    /** A token that is valid now. */
    Secret token() throws IOException;

    /** A personal access token. Prefer OAuth. */
    static Auth pat(Secret.Ref ref) {
        return ref::resolve;
    }

    /**
     * OAuth machine-to-machine: a service principal's client ID and secret are exchanged for a short-lived token.
     */
    static Auth oauthM2m(URI host, String clientId, Secret.Ref secretRef) {
        return new OAuthM2m(host, clientId, secretRef, HttpClient.newHttpClient());
    }

    final class OAuthM2m implements Auth {
        private static final ObjectMapper JSON = new ObjectMapper();
        private final URI host;
        private final String clientId;
        private final Secret.Ref secretRef;
        private final HttpClient http;
        private Secret cached;
        private Instant expires = Instant.EPOCH;

        OAuthM2m(URI host, String clientId, Secret.Ref secretRef, HttpClient http) {
            this.host = host;
            this.clientId = clientId;
            this.secretRef = secretRef;
            this.http = http;
        }

        @Override
        public synchronized Secret token() throws IOException {
            if (cached != null && Instant.now().isBefore(expires.minusSeconds(60))) {
                return cached;
            }
            String basic = Base64.getEncoder().encodeToString(
                    (clientId + ":" + secretRef.resolve().value()).getBytes(StandardCharsets.UTF_8));
            HttpRequest req = HttpRequest.newBuilder(host.resolve("/oidc/v1/token"))
                    .timeout(Duration.ofSeconds(30))
                    .header("Authorization", "Basic " + basic)
                    .header("Content-Type", "application/x-www-form-urlencoded")
                    .POST(HttpRequest.BodyPublishers.ofString("grant_type=client_credentials&scope="
                            + URLEncoder.encode("all-apis", StandardCharsets.UTF_8)))
                    .build();
            try {
                HttpResponse<String> res = http.send(req, HttpResponse.BodyHandlers.ofString());
                if (res.statusCode() != 200) {
                    // The body is not included: it can echo the request.
                    throw new IOException("Databricks refused the OAuth token request (HTTP " + res.statusCode() + ")");
                }
                JsonNode body = JSON.readTree(res.body());
                cached = Secret.of(body.path("access_token").asText());
                expires = Instant.now().plusSeconds(body.path("expires_in").asLong(3600));
                return cached;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while getting an OAuth token");
            }
        }
    }
}
