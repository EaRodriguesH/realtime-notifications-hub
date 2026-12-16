package com.earhickenbick.notifications.api;

import com.earhickenbick.notifications.api.service.NotificationHubService;
import com.earhickenbick.notifications.api.web.NotificationsController;
import com.earhickenbick.notifications.core.ClientDeduplicator;
import com.earhickenbick.notifications.core.NotificationEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.*;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class NotificationsHubIntegrationTest {

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate rest;

    @Autowired
    private ObjectMapper objectMapper;

    @Test
    void sseLastEventIdResumesWithoutLosingEventsAndClientDeduplicates() throws Exception {
        String topic = "sse-orders";
        // Publish 3 events before connecting
        List<Long> ids = new ArrayList<>();
        for (int i = 1; i <= 3; i++) {
            var res = rest.postForEntity("/api/v1/topics/" + topic + "/events",
                    new NotificationsController.PublishRequest("ORDER_UPDATED", Map.of("step", i)),
                    NotificationHubService.PublishResult.class);
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            ids.add(res.getBody().event().sequenceId());
        }

        // Reconnect with Last-Event-ID = ids.get(0) -> must receive ids[1], ids[2], plus a live event ids[3]
        HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        HttpRequest sseReq = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/v1/topics/" + topic + "/stream"))
                .header("Accept", "text/event-stream")
                .header("Last-Event-ID", String.valueOf(ids.get(0)))
                .GET()
                .build();

        HttpResponse<java.io.InputStream> response = client.send(sseReq, HttpResponse.BodyHandlers.ofInputStream());
        assertThat(response.statusCode()).isEqualTo(200);

        ClientDeduplicator dedupe = new ClientDeduplicator(100);
        List<Long> receivedSeqs = new CopyOnWriteArrayList<>();
        CountDownLatch gotThree = new CountDownLatch(3);

        ExecutorService readerPool = Executors.newSingleThreadExecutor();
        Future<?> readerFuture = readerPool.submit(() -> {
            try (BufferedReader br = new BufferedReader(new InputStreamReader(response.body(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.startsWith("data:")) {
                        String json = line.substring(5).trim();
                        NotificationEvent ev = objectMapper.readValue(json, NotificationEvent.class);
                        if (dedupe.acceptIfNew(ev.eventId())) {
                            receivedSeqs.add(ev.sequenceId());
                            gotThree.countDown();
                        }
                        if (receivedSeqs.size() >= 3) {
                            break;
                        }
                    }
                }
            } catch (Exception ignored) {}
        });

        // Publish 4th event live while SSE stream is open
        Thread.sleep(200);
        var liveRes = rest.postForEntity("/api/v1/topics/" + topic + "/events",
                new NotificationsController.PublishRequest("ORDER_SHIPPED", Map.of("step", 4)),
                NotificationHubService.PublishResult.class);
        long liveId = liveRes.getBody().event().sequenceId();

        assertThat(gotThree.await(8, TimeUnit.SECONDS)).isTrue();
        response.body().close();
        readerFuture.cancel(true);
        readerPool.shutdownNow();
        client.shutdownNow();

        assertThat(receivedSeqs).containsExactly(ids.get(1), ids.get(2), liveId);
    }

    @Test
    void webSocketFanOutReplayAckAndUndeliveredInbox() throws Exception {
        String topic = "ws-alerts";
        String subscriberId = "sub-mobile-1";

        var first = rest.postForEntity("/api/v1/topics/" + topic + "/events",
                new NotificationsController.PublishRequest("ALERT", Map.of("msg", "hello-1")),
                NotificationHubService.PublishResult.class).getBody().event();

        List<String> frames = new CopyOnWriteArrayList<>();
        CountDownLatch gotReplayAndLive = new CountDownLatch(2);
        CountDownLatch gotAck = new CountDownLatch(1);

        HttpClient client = HttpClient.newHttpClient();
        URI wsUri = URI.create("ws://localhost:" + port + "/ws/notifications?topic=" + topic
                + "&lastEventId=0&subscriberId=" + subscriberId);

        WebSocket ws = client.newWebSocketBuilder().buildAsync(wsUri, new WebSocket.Listener() {
            private final StringBuilder sb = new StringBuilder();
            @Override
            public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
                sb.append(data);
                if (last) {
                    String payload = sb.toString();
                    sb.setLength(0);
                    frames.add(payload);
                    if (payload.contains("\"ack_confirmed\"")) {
                        gotAck.countDown();
                    } else {
                        gotReplayAndLive.countDown();
                    }
                }
                webSocket.request(1);
                return CompletableFuture.completedFuture(null);
            }
        }).get(5, TimeUnit.SECONDS);

        // Publish a live event after WS connects
        var second = rest.postForEntity("/api/v1/topics/" + topic + "/events",
                new NotificationsController.PublishRequest("ALERT", Map.of("msg", "hello-2")),
                NotificationHubService.PublishResult.class).getBody().event();

        assertThat(gotReplayAndLive.await(5, TimeUnit.SECONDS)).isTrue();

        // Send ACK over WebSocket for first event
        ws.sendText("{\"action\":\"ack\",\"eventId\":\"" + first.eventId() + "\"}", true).get(5, TimeUnit.SECONDS);
        assertThat(gotAck.await(5, TimeUnit.SECONDS)).isTrue();

        // Undelivered inbox for subscriberId should now contain only the second event
        NotificationEvent[] undelivered = rest.getForObject(
                "/api/v1/subscribers/" + subscriberId + "/undelivered?topic=" + topic,
                NotificationEvent[].class);
        assertThat(undelivered).extracting(NotificationEvent::eventId).containsExactly(second.eventId());

        ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(3, TimeUnit.SECONDS);
        client.shutdownNow();
    }

    @Test
    void concurrentPublishersPersistAllEventsWithoutLossAndIdempotencyWorks() throws Exception {
        String topic = "conc-topic";
        int publishers = 20;
        int eventsPerPublisher = 2;
        ExecutorService pool = Executors.newFixedThreadPool(publishers);
        CountDownLatch gate = new CountDownLatch(1);
        List<Future<Long>> futures = new ArrayList<>();

        for (int p = 0; p < publishers; p++) {
            final int pubIdx = p;
            futures.add(pool.submit(() -> {
                gate.await();
                long lastSeq = 0;
                for (int j = 0; j < eventsPerPublisher; j++) {
                    var res = rest.postForEntity("/api/v1/topics/" + topic + "/events",
                            new NotificationsController.PublishRequest("TICK", Map.of("p", pubIdx, "j", j)),
                            NotificationHubService.PublishResult.class);
                    assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
                    lastSeq = res.getBody().event().sequenceId();
                }
                return lastSeq;
            }));
        }
        gate.countDown();
        for (Future<Long> f : futures) {
            assertThat(f.get(15, TimeUnit.SECONDS)).isGreaterThan(0L);
        }
        pool.shutdown();

        NotificationEvent[] persisted = rest.getForObject(
                "/api/v1/topics/" + topic + "/events?afterId=0&limit=100", NotificationEvent[].class);
        assertThat(persisted).hasSize(publishers * eventsPerPublisher);

        // Producer Idempotency-Key replay (200) and conflict (409)
        HttpHeaders idemHeaders = new HttpHeaders();
        idemHeaders.set("Idempotency-Key", "pub-key-1");
        var req1 = new NotificationsController.PublishRequest("PAYMENT", Map.of("orderId", 99));
        var r1 = rest.exchange("/api/v1/topics/" + topic + "/events", HttpMethod.POST,
                new HttpEntity<>(req1, idemHeaders), NotificationHubService.PublishResult.class);
        assertThat(r1.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        var r2 = rest.exchange("/api/v1/topics/" + topic + "/events", HttpMethod.POST,
                new HttpEntity<>(req1, idemHeaders), NotificationHubService.PublishResult.class);
        assertThat(r2.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(r2.getBody().replayed()).isTrue();
        assertThat(r2.getBody().event().eventId()).isEqualTo(r1.getBody().event().eventId());

        var differentReq = new NotificationsController.PublishRequest("PAYMENT", Map.of("orderId", 100));
        var conflict = rest.exchange("/api/v1/topics/" + topic + "/events", HttpMethod.POST,
                new HttpEntity<>(differentReq, idemHeaders), ProblemDetail.class);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Hub stats endpoint works
        ResponseEntity<Map> stats = rest.getForEntity("/api/v1/hub/stats", Map.class);
        assertThat(stats.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(((Number) stats.getBody().get("publishedCount")).longValue()).isGreaterThanOrEqualTo(41L);
    }
}
