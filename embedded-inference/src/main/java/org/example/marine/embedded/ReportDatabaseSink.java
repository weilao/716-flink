package org.example.marine.embedded;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;

/** A synchronous write cannot pass a checkpoint until the receiver confirms its commit. */
final class ReportDatabaseSink implements Sink<String> {
    private final URI endpoint;
    private final int timeoutMs;
    private final int attempts;

    ReportDatabaseSink(String endpoint, int timeoutMs, int attempts) {
        this.endpoint = URI.create(endpoint);
        if (!("http".equals(this.endpoint.getScheme()) || "https".equals(this.endpoint.getScheme()))
                || this.endpoint.getHost() == null || timeoutMs <= 0 || attempts <= 0) {
            throw new IllegalArgumentException("Invalid report database endpoint, timeout or attempts");
        }
        this.timeoutMs = timeoutMs;
        this.attempts = attempts;
    }

    @Override public SinkWriter<String> createWriter(WriterInitContext context) {
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(timeoutMs)).build();
        return new SinkWriter<>() {
            @Override public void write(String report, Context ignored) throws IOException, InterruptedException {
                deliver(client, report);
            }

            @Override public void flush(boolean endOfInput) {}
            @Override public void close() {}
        };
    }

    JsonNode lookup(HttpClient client, String id) throws IOException, InterruptedException {
        if (!id.matches("[a-f0-9]{64}")) throw new IOException("Invalid agent request ID");
        HttpRequest request = HttpRequest.newBuilder(URI.create(endpoint + "/" + id))
                .timeout(Duration.ofMillis(timeoutMs)).GET().build();
        var response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() != 200) throw new IOException("Report lookup HTTP " + response.statusCode());
        JsonNode result = EmbeddedJob.JSON.readTree(response.body());
        if (result == null || !id.equals(result.path("requestId").asText()) || !result.has("report"))
            throw new IOException("Unrecognized report lookup result");
        return result.get("report");
    }

    JsonNode deliver(HttpClient client, String report) throws IOException, InterruptedException {
        JsonNode key = EmbeddedJob.JSON.readTree(report).path("requestId");
        if (!key.isTextual() || key.asText().isBlank()) throw new IOException("Missing requestId");
        HttpRequest request = HttpRequest.newBuilder(endpoint).timeout(Duration.ofMillis(timeoutMs))
                .header("Content-Type", "application/json; charset=utf-8")
                .POST(HttpRequest.BodyPublishers.ofString(report, StandardCharsets.UTF_8)).build();
        for (int attempt = 1; ; attempt++) {
            try {
                return confirm(client, request, key.asText());
            } catch (IOException failure) {
                if (attempt == attempts) throw new IOException(
                        "Report delivery unconfirmed: " + key.asText() + " after " + attempt + " attempts", failure);
                Thread.sleep(Math.min(1000L, 100L * attempt));
            }
        }
    }

    private JsonNode confirm(HttpClient client, HttpRequest request, String id)
            throws IOException, InterruptedException {
        var pending = client.sendAsync(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        try {
            var response = pending.get(timeoutMs, TimeUnit.MILLISECONDS);
            if (response.statusCode() != 200) throw new IOException("Sink HTTP " + response.statusCode());
            JsonNode ack = EmbeddedJob.JSON.readTree(response.body());
            if (ack == null || !id.equals(ack.path("requestId").asText())
                    || !java.util.Set.of("inserted", "exists").contains(ack.path("delivery").asText())) {
                throw new IOException("Unrecognized database acknowledgement");
            }
            return ack;
        } catch (ExecutionException | TimeoutException failure) {
            throw new IOException("Database acknowledgement unavailable", failure);
        } finally {
            if (!pending.isDone()) pending.cancel(true);
        }
    }
}
