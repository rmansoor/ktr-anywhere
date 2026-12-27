// SPDX-License-Identifier: Apache-2.0
package io.github.rmansoor.ktra.flink;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.rmansoor.ktra.secret.Secret;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Client for the Flink SQL Gateway REST API (version 3). A session keeps temporary tables, so the setup statements and
 * the inserts of one program run in one session. The bearer token, when there is one, is only put in the request
 * header, and never in a log or an exception message.
 */
public final class GatewayClient {

    public enum State { INITIALIZING, PENDING, RUNNING, FINISHED, CANCELED, TIMEOUT, ERROR, CLOSED;
        public boolean isTerminal() { return this == FINISHED || this == CANCELED || this == TIMEOUT
                || this == ERROR || this == CLOSED; }
    }

    private static final ObjectMapper JSON = new ObjectMapper();

    private final URI base;
    private final Supplier<Secret> token;
    private final HttpClient http;

    /**
     * @param base            the gateway URL, such as https://flink-gateway.example.com:8083
     * @param token           a bearer token for a gateway behind an authenticating proxy, or null
     * @param allowInsecureHttp accept plain http for a host that is not this machine. The gateway has no login of its
     *                        own, so use this only inside a network that you trust
     */
    public GatewayClient(URI base, Supplier<Secret> token, boolean allowInsecureHttp) {
        this(base, token, allowInsecureHttp, HttpClient.newHttpClient());
    }

    GatewayClient(URI base, Supplier<Secret> token, boolean allowInsecureHttp, HttpClient http) {
        validate(base, allowInsecureHttp);
        this.base = base;
        this.token = token;
        this.http = http;
    }

    static void validate(URI u, boolean allowInsecureHttp) {
        String scheme = u.getScheme();
        boolean loopback = "127.0.0.1".equals(u.getHost()) || "localhost".equals(u.getHost());
        boolean schemeOk = "https".equals(scheme) || ("http".equals(scheme) && (loopback || allowInsecureHttp));
        if (!schemeOk || u.getHost() == null || u.getUserInfo() != null || u.getQuery() != null
                || (u.getPath() != null && !u.getPath().isEmpty() && !u.getPath().equals("/"))) {
            throw new IllegalArgumentException("The gateway URL must be https (http only for this machine, or with "
                    + "--allow-insecure-http true), with no user info, path or query");
        }
    }

    public String openSession(Map<String, String> properties) throws IOException {
        ObjectNode body = JSON.createObjectNode();
        body.put("sessionName", "ktra");
        ObjectNode props = body.putObject("properties");
        properties.forEach(props::put);
        return JSON.readTree(send("POST", "/v3/sessions", body.toString())).path("sessionHandle").asText();
    }

    public String submit(String session, String sql) throws IOException {
        ObjectNode body = JSON.createObjectNode();
        body.put("statement", sql);
        return JSON.readTree(send("POST", "/v3/sessions/" + id(session) + "/statements", body.toString()))
                .path("operationHandle").asText();
    }

    public State status(String session, String operation) throws IOException {
        String s = JSON.readTree(send("GET", "/v3/sessions/" + id(session) + "/operations/" + id(operation)
                + "/status", null)).path("status").asText();
        return State.valueOf(s);
    }

    /** The id of the Flink job that an INSERT started, or null. */
    public String jobId(String session, String operation) throws IOException {
        String id = JSON.readTree(send("GET", "/v3/sessions/" + id(session) + "/operations/" + id(operation)
                + "/result/0", null)).path("jobID").asText("");
        return id.isEmpty() ? null : id;
    }

    /** The rows of a finished statement such as SHOW JOBS, as text. First chunk only. */
    public List<List<String>> rows(String session, String operation) throws IOException {
        JsonNode data = JSON.readTree(send("GET", "/v3/sessions/" + id(session) + "/operations/" + id(operation)
                + "/result/0", null)).path("results").path("data");
        List<List<String>> out = new ArrayList<>();
        for (JsonNode row : data) {
            List<String> cells = new ArrayList<>();
            row.path("fields").forEach(f -> cells.add(f.isNull() ? null : f.asText()));
            out.add(cells);
        }
        return out;
    }

    /** A short description of why an operation failed. */
    public String errorOf(String session, String operation) {
        try {
            send("GET", "/v3/sessions/" + id(session) + "/operations/" + id(operation) + "/result/0", null);
            return "The statement failed";
        } catch (IOException e) {
            return shorten(e.getMessage());
        }
    }

    public void cancel(String session, String operation) throws IOException {
        send("POST", "/v3/sessions/" + id(session) + "/operations/" + id(operation) + "/cancel", "");
    }

    public void closeSession(String session) throws IOException {
        send("DELETE", "/v3/sessions/" + id(session), null);
    }

    private static String id(String handle) {
        if (handle == null || !handle.matches("[A-Za-z0-9-]+")) {
            throw new IllegalArgumentException("Unexpected handle");
        }
        return handle;
    }

    private String send(String method, String path, String body) throws IOException {
        HttpRequest.Builder b = HttpRequest.newBuilder(base.resolve(path)).timeout(Duration.ofSeconds(60))
                .header("Content-Type", "application/json");
        if (token != null) {
            b.header("Authorization", "Bearer " + token.get().value());
        }
        b.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        try {
            HttpResponse<String> res = http.send(b.build(), HttpResponse.BodyHandlers.ofString());
            if (res.statusCode() / 100 != 2) {
                throw new IOException(method + " " + path.replaceAll("/[0-9a-f-]{36}", "/...") + " failed with HTTP "
                        + res.statusCode() + ": " + errorText(res.body()));
            }
            return res.body();
        } catch (java.net.ConnectException | java.net.http.HttpConnectTimeoutException e) {
            throw new IOException("Cannot connect to " + base + " (" + (e.getMessage() == null
                    ? e.getClass().getSimpleName() : e.getMessage()) + ")", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted");
        }
    }

    private static String errorText(String body) {
        try {
            JsonNode errors = JSON.readTree(body).path("errors");
            StringBuilder sb = new StringBuilder();
            errors.forEach(e -> sb.append(e.asText()).append('\n'));
            return sb.length() == 0 ? body : sb.toString();
        } catch (IOException e) {
            return body;
        }
    }

    /** The deepest "Caused by" line of a stack trace, which is the real reason, or the first line. */
    static String shorten(String text) {
        String cause = null;
        for (String line : text.split("\n")) {
            String t = line.trim();
            if (t.startsWith("Caused by:")) {
                cause = t.substring("Caused by:".length()).trim();
            }
        }
        String msg = cause != null ? cause : text.strip().split("\n")[0];
        int dot = msg.indexOf(": ");
        if (dot > 0 && msg.substring(0, dot).matches("[A-Za-z0-9_.$]+")) {
            msg = msg.substring(dot + 2);
        }
        return msg.length() > 600 ? msg.substring(0, 600) + "..." : msg;
    }
}
