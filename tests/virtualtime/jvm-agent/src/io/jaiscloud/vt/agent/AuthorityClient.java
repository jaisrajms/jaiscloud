package io.jaiscloud.vt.agent;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/** Minimal HTTP/SSE client for the test-only mock authority workload protocol v1. */
final class AuthorityClient {
    static final String PROTOCOL_VERSION = "1.0.0";

    interface EventHandler {
        void onEvent(Map<String, Object> event) throws Exception;
    }

    static final class ApiError extends RuntimeException {
        final int http;
        final String code;
        final boolean retryable;
        final Map<String, Object> body;

        ApiError(int http, String code, String message, boolean retryable, Map<String, Object> body) {
            super(code + " (HTTP " + http + "): " + message);
            this.http = http;
            this.code = code;
            this.retryable = retryable;
            this.body = body;
        }
    }

    private final String baseUrl;
    private final String token;
    final String worldId;
    final String participantId;
    private volatile String epoch = "";
    private volatile String incarnation = "";
    private volatile long sequence = 0;

    AuthorityClient(AgentConfig cfg) {
        String base = cfg.endpoint;
        while (base.endsWith("/")) {
            base = base.substring(0, base.length() - 1);
        }
        this.baseUrl = base;
        this.token = cfg.token;
        this.worldId = cfg.worldId;
        this.participantId = cfg.participantId;
    }

    String epoch() {
        return epoch;
    }

    String incarnation() {
        return incarnation;
    }

    long sequence() {
        return sequence;
    }

    static String formatTime(long epochMillis) {
        return Instant.ofEpochMilli(epochMillis).toString();
    }

    Map<String, Object> identity() {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("protocol_version", PROTOCOL_VERSION);
        m.put("world_id", worldId);
        m.put("participant_id", participantId);
        if (epoch.length() > 0) {
            m.put("epoch", epoch);
        }
        if (incarnation.length() > 0) {
            m.put("incarnation", incarnation);
        }
        return m;
    }

    static long parseTimeMillis(String s) {
        if (s == null || s.length() == 0) {
            return 0;
        }
        return Instant.parse(s).toEpochMilli();
    }

    Map<String, Object> post(String path, Map<String, Object> body) {
        try {
            HttpURLConnection conn = (HttpURLConnection) new URL(baseUrl + path).openConnection();
            conn.setRequestMethod("POST");
            conn.setConnectTimeout(5000);
            conn.setReadTimeout(15000);
            conn.setDoOutput(true);
            conn.setRequestProperty("Content-Type", "application/json");
            conn.setRequestProperty("Authorization", "Bearer " + token);
            byte[] raw = Json.stringify(body).getBytes(StandardCharsets.UTF_8);
            OutputStream os = conn.getOutputStream();
            try {
                os.write(raw);
            } finally {
                os.close();
            }
            int status = conn.getResponseCode();
            InputStream is = status >= 400 ? conn.getErrorStream() : conn.getInputStream();
            String text = readAll(is);
            Object parsed = text.length() == 0 ? new LinkedHashMap<String, Object>() : Json.parse(text);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = parsed instanceof Map ? (Map<String, Object>) parsed : new LinkedHashMap<String, Object>();
            if (status >= 400) {
                throw apiError(status, out);
            }
            return out;
        } catch (ApiError e) {
            throw e;
        } catch (IOException e) {
            throw new RuntimeException("authority transport error: " + e.getMessage(), e);
        }
    }

    @SuppressWarnings("unchecked")
    static ApiError apiError(int status, Map<String, Object> body) {
        String code = "VirtualTimeUnavailable";
        String message = "authority error";
        boolean retryable = false;
        if (body != null && body.get("error") instanceof Map) {
            Map<String, Object> er = (Map<String, Object>) body.get("error");
            Object c = er.get("code");
            Object m = er.get("message");
            Object r = er.get("retryable");
            if (c instanceof String) {
                code = (String) c;
            }
            if (m instanceof String) {
                message = (String) m;
            }
            retryable = Boolean.TRUE.equals(r);
        }
        return new ApiError(status, code, message, retryable, body);
    }

    private static String readAll(InputStream is) throws IOException {
        if (is == null) {
            return "";
        }
        ByteArrayOutputStream bos = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = is.read(buf)) >= 0) {
            bos.write(buf, 0, n);
        }
        return new String(bos.toByteArray(), StandardCharsets.UTF_8);
    }

    Map<String, Object> attach(String attachId, String expectedEpoch, String requestedIncarnation, long maxCatchUpEvents) {
        Map<String, Object> body = new LinkedHashMap<String, Object>();
        body.put("protocol_version", PROTOCOL_VERSION);
        body.put("world_id", worldId);
        body.put("participant_id", participantId);
        body.put("attach_id", attachId);
        if (expectedEpoch != null && expectedEpoch.length() > 0) {
            body.put("expected_epoch", expectedEpoch);
        }
        if (requestedIncarnation != null && requestedIncarnation.length() > 0) {
            body.put("requested_incarnation", requestedIncarnation);
        }
        Map<String, Object> limits = new LinkedHashMap<String, Object>();
        limits.put("max_catch_up_events", maxCatchUpEvents > 0 ? maxCatchUpEvents : 100000);
        limits.put("max_same_instant_cascades", 10000);
        limits.put("max_pending_timers", 100000);
        limits.put("max_trace_events", 10000);
        body.put("client_limits", limits);
        Map<String, Object> resp = post("/v1/attach", body);
        Object e = resp.get("epoch");
        if (e instanceof String) {
            epoch = (String) e;
        }
        Object inc = resp.get("incarnation");
        if (inc instanceof String) {
            incarnation = (String) inc;
        }
        Object seq = resp.get("snapshot_sequence");
        if (seq instanceof Number) {
            sequence = ((Number) seq).longValue();
        }
        return resp;
    }

    void stream(long since, EventHandler handler) throws Exception {
        String url = baseUrl + "/v1/stream?since=" + URLEncoder.encode(Long.toString(since), "UTF-8");
        HttpURLConnection conn = (HttpURLConnection) new URL(url).openConnection();
        conn.setRequestMethod("GET");
        conn.setConnectTimeout(5000);
        conn.setReadTimeout(0);
        conn.setRequestProperty("Authorization", "Bearer " + token);
        conn.setRequestProperty("X-Virtual-Time-Protocol", PROTOCOL_VERSION);
        conn.setRequestProperty("X-Virtual-Time-World", worldId);
        conn.setRequestProperty("X-Virtual-Time-Participant", participantId);
        if (epoch.length() > 0) {
            conn.setRequestProperty("X-Virtual-Time-Epoch", epoch);
        }
        if (incarnation.length() > 0) {
            conn.setRequestProperty("X-Virtual-Time-Incarnation", incarnation);
        }
        conn.setRequestProperty("Accept", "text/event-stream");
        int status = conn.getResponseCode();
        if (status >= 400) {
            String text = readAll(conn.getErrorStream());
            Object parsed = text.length() == 0 ? new LinkedHashMap<String, Object>() : Json.parse(text);
            @SuppressWarnings("unchecked")
            Map<String, Object> out = parsed instanceof Map ? (Map<String, Object>) parsed : new LinkedHashMap<String, Object>();
            throw apiError(status, out);
        }
        BufferedReader reader = new BufferedReader(new InputStreamReader(conn.getInputStream(), StandardCharsets.UTF_8));
        StringBuilder data = new StringBuilder();
        try {
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.length() == 0) {
                    if (data.length() > 0) {
                        Object parsed = Json.parse(data.toString());
                        @SuppressWarnings("unchecked")
                        Map<String, Object> ev = (Map<String, Object>) parsed;
                        Object seq = ev.get("sequence");
                        if (seq instanceof Number) {
                            long s = ((Number) seq).longValue();
                            if (s > sequence) {
                                sequence = s;
                            }
                        }
                        handler.onEvent(ev);
                        data.setLength(0);
                    }
                    continue;
                }
                if (line.startsWith(":")) {
                    continue;
                }
                if (line.startsWith("data:")) {
                    String piece = line.substring(5);
                    if (piece.startsWith(" ")) {
                        piece = piece.substring(1);
                    }
                    if (data.length() > 0) {
                        data.append('\n');
                    }
                    data.append(piece);
                }
                // id: lines are represented inside the JSON data envelope; no
                // separate Last-Event-ID tracking is required by the fixture.
            }
        } finally {
            reader.close();
            conn.disconnect();
        }
    }

    Map<String, Object> registerTimer(String timerId, String idempotencyKey, String ownerId, long dueMillis,
                                      String kind, Map<String, Object> payload, String wakeToken, String drainToken) {
        Map<String, Object> body = identity();
        body.put("timer_id", timerId);
        body.put("idempotency_key", idempotencyKey);
        body.put("owner_id", ownerId);
        body.put("due_time", formatTime(dueMillis));
        if (kind != null) {
            body.put("kind", kind);
        }
        if (payload != null) {
            body.put("payload", payload);
        }
        if (wakeToken != null && wakeToken.length() > 0) {
            body.put("wake_token", wakeToken);
        }
        if (drainToken != null && drainToken.length() > 0) {
            body.put("drain_token", drainToken);
        }
        return post("/v1/timers", body);
    }

    Map<String, Object> cancelTimer(String timerId, String wakeToken, String drainToken) {
        Map<String, Object> body = identity();
        if (wakeToken != null && wakeToken.length() > 0) {
            body.put("wake_token", wakeToken);
        }
        if (drainToken != null && drainToken.length() > 0) {
            body.put("drain_token", drainToken);
        }
        return post("/v1/timers/" + encodePath(timerId) + "/cancel", body);
    }

    Map<String, Object> ready(String slotId, String status, String drainToken, java.util.List<Map<String, Object>> timers) {
        Map<String, Object> body = identity();
        body.put("slot_id", slotId);
        body.put("status", status);
        if (drainToken != null) {
            body.put("drain_token", drainToken);
        }
        body.put("pending_timers", timers);
        return post("/v1/slots/" + encodePath(slotId) + "/ready", body);
    }

    Map<String, Object> cancelAck(String slotId, String status) {
        Map<String, Object> body = identity();
        body.put("slot_id", slotId);
        body.put("status", status);
        return post("/v1/slots/" + encodePath(slotId) + "/cancel-ack", body);
    }

    Map<String, Object> complete(String slotId, String status, String reason) {
        Map<String, Object> body = identity();
        body.put("slot_id", slotId);
        body.put("status", status);
        if (reason != null) {
            body.put("reason", reason);
        }
        return post("/v1/slots/" + encodePath(slotId) + "/complete", body);
    }

    Map<String, Object> commitAck(String slotId, String status) {
        Map<String, Object> body = identity();
        body.put("slot_id", slotId);
        body.put("status", status);
        return post("/v1/slots/" + encodePath(slotId) + "/commit-ack", body);
    }

    Map<String, Object> wakeAck(String wakeId, String slotId, String result, java.util.List<String> cascaded,
                                String error) {
        Map<String, Object> body = identity();
        body.put("slot_id", slotId);
        body.put("result", result);
        if (cascaded != null && cascaded.size() > 0) {
            body.put("cascaded_timer_ids", cascaded);
        }
        if (error != null) {
            body.put("error", error);
        }
        return post("/v1/wakes/" + encodePath(wakeId) + "/ack", body);
    }

    private static String encodePath(String s) {
        try {
            return URLEncoder.encode(s, "UTF-8").replace("+", "%20");
        } catch (Exception e) {
            return s;
        }
    }
}
