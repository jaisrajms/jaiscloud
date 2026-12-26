package io.jaiscloud.vt.agent;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Runtime participant for the test-only mock JVM agent. It speaks the frozen
 * workload protocol to the mock authority test double, bridges Quartz hooks to
 * virtual time, and journals wake acknowledgements for duplicate delivery.
 */
final class AgentRuntime {
    static final class TimerRecord {
        String timerId;
        String idempotencyKey;
        String ownerId;
        long dueMillis;
        String leaseToken;
        boolean drain;
        Runnable handler;
        Object scheduler;
        Object jobKey;
        String jobKeyString;
    }

    static final class JournalEntry {
        String result;
        List<String> cascaded;
        String error;
    }

    final AgentConfig cfg;
    final AuthorityClient client;
    private final String sessionNonce = java.util.UUID.randomUUID().toString();

    private volatile long virtualMillis;
    private volatile boolean stopped;
    private volatile String phase = "idle";
    private volatile String abortCode = "";
    private volatile String currentSlotId = "";
    private volatile long currentSlotTimeMillis;
    private volatile String drainToken = "";
    private volatile String currentWakeTimerId = "";
    private volatile String currentWakeToken = "";
    private final ThreadLocal<Boolean> inWake = new ThreadLocal<Boolean>();
    private final ThreadLocal<List<String>> wakeCascades = new ThreadLocal<List<String>>();

    private final Object lock = new Object();
    private final Map<String, TimerRecord> timers = new HashMap<String, TimerRecord>();
    private final Map<String, JournalEntry> journal = new HashMap<String, JournalEntry>();

    final AtomicLong attachCount = new AtomicLong();
    final AtomicLong slotCount = new AtomicLong();
    final AtomicLong wakeExecutionCount = new AtomicLong();
    final AtomicLong duplicateWakeCount = new AtomicLong();
    final AtomicLong duplicateAckCount = new AtomicLong();
    final AtomicLong timerRegisterCount = new AtomicLong();
    final AtomicLong timerCancelCount = new AtomicLong();
    final AtomicLong jobStartCount = new AtomicLong();
    final AtomicLong jobEndCount = new AtomicLong();
    final AtomicInteger activeJobs = new AtomicInteger();
    final AtomicLong completedJobs = new AtomicLong();
    final AtomicInteger trackedTasks = new AtomicInteger();
    final AtomicLong waitStartCount = new AtomicLong();
    final AtomicLong waitEndCount = new AtomicLong();
    final AtomicLong protocolErrorCount = new AtomicLong();
    final AtomicLong reconnectCount = new AtomicLong();

    private PrintWriter eventLog;
    private Thread streamThread;
    private static final Object EVENT_LOG_LOCK = new Object();

    AgentRuntime(AgentConfig cfg) {
        this.cfg = cfg;
        this.client = new AuthorityClient(cfg);
        if (cfg.eventLogPath != null && cfg.eventLogPath.length() > 0) {
            try {
                eventLog = new PrintWriter(new FileWriter(cfg.eventLogPath, true), true);
            } catch (Exception e) {
                System.err.println("[vt-agent] cannot open event log " + cfg.eventLogPath + ": " + e);
            }
        }
    }

    void start() {
        String attachId = cfg.participantId + "-" + sessionNonce + "-attach-1";
        Map<String, Object> resp = client.attach(attachId, "", "", 1000000);
        attachCount.incrementAndGet();
        virtualMillis = AuthorityClient.parseTimeMillis(string(resp.get("committed_time")));
        logEvent("attach", mapOf("incarnation", client.incarnation(), "epoch", client.epoch(),
                "committed_time_ms", virtualMillis, "snapshot_sequence", client.sequence()));
        Runtime.getRuntime().addShutdownHook(new Thread(new Runnable() {
            public void run() {
                writeMetricsFile();
                closeLog();
            }
        }, "vt-agent-shutdown"));
        streamThread = new Thread(new Runnable() {
            public void run() {
                streamLoop();
            }
        }, "vt-agent-stream");
        streamThread.setDaemon(true);
        streamThread.start();
    }

    private void streamLoop() {
        int failures = 0;
        while (!stopped) {
            try {
                long since = client.sequence();
                client.stream(since, new AuthorityClient.EventHandler() {
                    public void onEvent(Map<String, Object> event) throws Exception {
                        handleEvent(event);
                    }
                });
                if (stopped) {
                    return;
                }
                // Stream EOF/disconnect: reconnect with a fresh logical attach.
                failures = 0;
            } catch (AuthorityClient.ApiError e) {
                protocolErrorCount.incrementAndGet();
                logEvent("protocol_error", mapOf("code", e.code, "http", e.http, "message", e.getMessage()));
                if (isFatal(e.code)) {
                    failFast("fatal protocol error " + e.code + ": " + e.getMessage());
                    return;
                }
                if (!"ResyncRequired".equals(e.code)) {
                    failures++;
                }
            } catch (Exception e) {
                if (stopped) {
                    return;
                }
                failures++;
                protocolErrorCount.incrementAndGet();
                logEvent("stream_error", mapOf("error", String.valueOf(e)));
            }
            if (stopped) {
                return;
            }
            if (failures > cfg.reconnectAttempts) {
                if (cfg.strict) {
                    failFast("reconnect attempt budget exhausted (" + cfg.reconnectAttempts + ")");
                }
                return;
            }
            long sleep = Math.min(cfg.reconnectCapMs, cfg.reconnectBaseMs * (1L << Math.min(6, failures)));
            if (sleep > 0) {
                try {
                    Thread.sleep(sleep);
                } catch (InterruptedException ie) {
                    return;
                }
            }
            if (!reconnect()) {
                failures++;
                continue;
            }
            failures = 0;
        }
    }

    private boolean reconnect() {
        try {
            String attachId = cfg.participantId + "-" + sessionNonce + "-reconnect-" + (reconnectCount.incrementAndGet());
            Map<String, Object> resp = client.attach(attachId, client.epoch(), client.incarnation(), 1000000);
            attachCount.incrementAndGet();
            long committed = AuthorityClient.parseTimeMillis(string(resp.get("committed_time")));
            synchronized (lock) {
                if (committed > 0) {
                    virtualMillis = committed;
                }
            }
            logEvent("reconnect_attach", mapOf("incarnation", client.incarnation(), "epoch", client.epoch(),
                    "committed_time_ms", virtualMillis, "snapshot_sequence", client.sequence()));
            adoptSnapshot(resp);
            return true;
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("reconnect_error", mapOf("code", e.code, "http", e.http));
            if (isFatal(e.code)) {
                failFast("fatal attach error " + e.code);
            }
            return false;
        } catch (Exception e) {
            logEvent("reconnect_error", mapOf("error", String.valueOf(e)));
            return false;
        }
    }

    @SuppressWarnings("unchecked")
    private void adoptSnapshot(Map<String, Object> resp) {
        if (!(resp.get("active_slot") instanceof Map)) {
            return;
        }
        Map<String, Object> active = (Map<String, Object>) resp.get("active_slot");
        String slotId = string(active.get("slot_id"));
        String slotPhase = string(active.get("phase"));
        long slotTime = AuthorityClient.parseTimeMillis(string(active.get("slot_time")));
        if (slotPhase.equals("preparing") && string(active.get("ready_status")).length() == 0) {
            Map<String, Object> begin = new LinkedHashMap<String, Object>();
            begin.put("slot_id", slotId);
            begin.put("slot_time", string(active.get("slot_time")));
            begin.put("drain_token", string(active.get("drain_token")));
            handleSlotBegin(begin);
        }
        if (active.get("outstanding_wake") instanceof Map) {
            Map<String, Object> ow = (Map<String, Object>) active.get("outstanding_wake");
            Map<String, Object> wake = new LinkedHashMap<String, Object>(ow);
            wake.put("slot_id", slotId);
            handleWake(wake);
        }
        if (slotPhase.equals("draining") && string(active.get("complete_status")).length() == 0) {
            handleSlotDrain(slotId, slotTime);
        }
        if (slotPhase.equals("committed") && !Boolean.TRUE.equals(active.get("commit_ack"))) {
            handleSlotCommit(slotId, slotTime);
        }
    }

    private static boolean isFatal(String code) {
        return "VirtualTimeUnauthorized".equals(code) || "VirtualTimeWorldMismatch".equals(code)
                || "VirtualTimeParticipantMismatch".equals(code) || "VirtualTimeEpochMismatch".equals(code)
                || "VirtualTimeIncarnationSuperseded".equals(code) || "VirtualTimeProtocolUnsupported".equals(code)
                || "LimitsIncompatible".equals(code) || "ParticipantRecoveryRequired".equals(code);
    }

    static void failFast(String message) {
        System.err.println("[vt-agent] FAIL-FAST: " + message);
        System.err.flush();
        System.out.flush();
        Runtime.getRuntime().halt(2);
    }

    long virtualNowMillis() {
        return virtualMillis;
    }

    long committedishVirtualMillis() {
        return virtualMillis;
    }

    void setVirtualMillis(long ms) {
        boolean changed = ms != virtualMillis;
        virtualMillis = ms;
        if (changed) {
            synchronized (lock) {
                lock.notifyAll();
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void handleEvent(Map<String, Object> event) throws Exception {
        String type = string(event.get("type"));
        Map<String, Object> payload = event.get("payload") instanceof Map
                ? (Map<String, Object>) event.get("payload") : new LinkedHashMap<String, Object>();
        if ("slot_begin".equals(type)) {
            handleSlotBegin(payload);
        } else if ("slot_cancel".equals(type)) {
            handleSlotCancel(payload);
        } else if ("slot_activate".equals(type)) {
            handleSlotActivate(payload);
        } else if ("wake".equals(type)) {
            handleWake(payload);
        } else if ("slot_drain".equals(type)) {
            handleSlotDrain(string(payload.get("slot_id")), AuthorityClient.parseTimeMillis(string(payload.get("slot_time"))));
        } else if ("slot_commit".equals(type)) {
            handleSlotCommit(string(payload.get("slot_id")), AuthorityClient.parseTimeMillis(string(payload.get("slot_time"))));
        } else if ("slot_abort".equals(type)) {
            handleSlotAbort(payload);
        } else if ("fatal".equals(type)) {
            failFast("authority fatal event: " + payload);
        }
    }

    private void handleSlotBegin(Map<String, Object> payload) {
        String slotId = string(payload.get("slot_id"));
        long slotTime = AuthorityClient.parseTimeMillis(string(payload.get("slot_time")));
        synchronized (lock) {
            phase = "preparing";
            currentSlotId = slotId;
            currentSlotTimeMillis = slotTime;
            drainToken = string(payload.get("drain_token"));
        }
        slotCount.incrementAndGet();
        logEvent("slot_begin", mapOf("slot_id", slotId, "slot_time_ms", slotTime,
                "target_time", string(payload.get("target_time"))));
        List<Map<String, Object>> snap = new ArrayList<Map<String, Object>>();
        synchronized (lock) {
            for (TimerRecord r : timers.values()) {
                if (r.dueMillis <= slotTime || r.drain) {
                    Map<String, Object> t = new LinkedHashMap<String, Object>();
                    t.put("timer_id", r.timerId);
                    t.put("owner_id", r.ownerId);
                    t.put("due_time", AuthorityClient.formatTime(r.dueMillis));
                    t.put("lease_token", r.leaseToken);
                    snap.add(t);
                }
            }
        }
        Collections.sort(snap, new java.util.Comparator<Map<String, Object>>() {
            public int compare(Map<String, Object> a, Map<String, Object> b) {
                return string(a.get("timer_id")).compareTo(string(b.get("timer_id")));
            }
        });
        try {
            client.ready(slotId, "ready", drainToken, snap);
            logEvent("slot_ready", mapOf("slot_id", slotId, "timers", snap.size()));
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("slot_ready_error", mapOf("code", e.code, "message", e.getMessage()));
        }
    }

    private void handleSlotCancel(Map<String, Object> payload) {
        String slotId = string(payload.get("slot_id"));
        synchronized (lock) {
            for (TimerRecord r : timers.values()) {
                r.drain = false;
            }
        }
        try {
            client.cancelAck(slotId, "ok");
            logEvent("slot_cancel_ack", mapOf("slot_id", slotId, "reason", string(payload.get("reason"))));
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("slot_cancel_ack_error", mapOf("code", e.code));
        }
    }

    private void handleSlotActivate(Map<String, Object> payload) {
        String slotId = string(payload.get("slot_id"));
        long slotTime = AuthorityClient.parseTimeMillis(string(payload.get("slot_time")));
        synchronized (lock) {
            phase = "active";
            currentSlotId = slotId;
            currentSlotTimeMillis = slotTime;
        }
        setVirtualMillis(slotTime);
        logEvent("slot_activate", mapOf("slot_id", slotId, "slot_time_ms", slotTime));
    }

    private void handleSlotDrain(String slotId, long slotTime) {
        String status = "ok";
        String reason = "";
        int jobs = activeJobs.get();
        int tasks = trackedTasks.get();
        synchronized (lock) {
            phase = "draining";
        }
        boolean dueLeft = false;
        synchronized (lock) {
            for (TimerRecord r : timers.values()) {
                if (r.dueMillis <= currentSlotTimeMillis && r.handler != null) {
                    // Quartz targets are removed on ack; a remaining virtual
                    // handler due <= slot_time means untracked cascade work.
                    dueLeft = true;
                    break;
                }
            }
        }
        if (jobs != 0 || tasks != 0 || dueLeft) {
            status = "incomplete";
            reason = "activeJobs=" + jobs + " trackedTasks=" + tasks + " dueTimerLeft=" + dueLeft;
        }
        try {
            client.complete(slotId, status, reason);
            logEvent("slot_complete", mapOf("slot_id", slotId, "status", status, "reason", reason));
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("slot_complete_error", mapOf("code", e.code));
        }
    }

    private void handleSlotCommit(String slotId, long slotTime) {
        synchronized (lock) {
            phase = "idle";
            for (TimerRecord r : timers.values()) {
                r.drain = false;
            }
        }
        if (slotTime > 0) {
            setVirtualMillis(slotTime);
        }
        try {
            client.commitAck(slotId, "ok");
            logEvent("slot_commit_ack", mapOf("slot_id", slotId, "slot_time_ms", slotTime));
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("slot_commit_ack_error", mapOf("code", e.code));
        }
    }

    private void handleSlotAbort(Map<String, Object> payload) {
        String slotId = string(payload.get("slot_id"));
        String code = string(payload.get("code"));
        synchronized (lock) {
            phase = "incomplete";
            abortCode = code;
            drainToken = "";
            lock.notifyAll();
        }
        logEvent("slot_abort", mapOf("slot_id", slotId, "code", code, "detail", string(payload.get("detail"))));
    }

    private void handleWake(Map<String, Object> payload) {
        String slotId = string(payload.get("slot_id"));
        String wakeId = string(payload.get("wake_id"));
        String timerId = string(payload.get("timer_id"));
        String lease = string(payload.get("lease_token"));
        String key = slotId + "|" + wakeId + "|" + lease;
        JournalEntry existing;
        synchronized (lock) {
            existing = journal.get(key);
        }
        if (existing != null) {
            duplicateWakeCount.incrementAndGet();
            try {
                client.wakeAck(wakeId, slotId, existing.result, existing.cascaded, existing.error);
                duplicateAckCount.incrementAndGet();
                logEvent("wake_duplicate", mapOf("wake_id", wakeId, "timer_id", timerId, "result", existing.result));
            } catch (AuthorityClient.ApiError e) {
                protocolErrorCount.incrementAndGet();
                logEvent("wake_duplicate_ack_error", mapOf("code", e.code, "message", e.getMessage()));
            }
            return;
        }
        wakeExecutionCount.incrementAndGet();
        TimerRecord rec;
        synchronized (lock) {
            rec = timers.get(timerId);
        }
        String result = "ok";
        String error = null;
        List<String> cascaded = new ArrayList<String>();
        inWake.set(Boolean.TRUE);
        wakeCascades.set(cascaded);
        String prevTimer = currentWakeTimerId;
        currentWakeTimerId = timerId;
        currentWakeToken = lease;
        try {
            if (rec == null) {
                result = "incomplete";
                error = "no handler registered for timer " + timerId;
            } else if (rec.handler != null) {
                try {
                    rec.handler.run();
                } catch (Throwable t) {
                    result = "failed";
                    error = String.valueOf(t);
                    logEvent("handler_error", mapOf("timer_id", timerId, "error", error));
                }
            } else if (rec.scheduler != null) {
                QuartzResult qr = executeQuartzTrigger(rec);
                result = qr.result;
                error = qr.error;
            } else {
                result = "failed";
                error = "timer has no handler or quartz target";
            }
        } finally {
            inWake.remove();
            wakeCascades.remove();
            currentWakeTimerId = prevTimer;
            currentWakeToken = "";
        }
        JournalEntry je = new JournalEntry();
        je.result = result;
        je.cascaded = new ArrayList<String>(cascaded);
        je.error = error;
        synchronized (lock) {
            journal.put(key, je);
            timers.remove(timerId);
        }
        try {
            client.wakeAck(wakeId, slotId, result, cascaded, error);
            logEvent("wake_ack", mapOf("wake_id", wakeId, "timer_id", timerId, "result", result,
                    "cascaded", cascaded.size(), "error", error));
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("wake_ack_error", mapOf("code", e.code, "message", e.getMessage()));
        }
    }

    private static final class QuartzResult {
        String result;
        String error;
    }

    private QuartzResult executeQuartzTrigger(TimerRecord rec) {
        QuartzResult out = new QuartzResult();
        Method trigger = null;
        Object[] callArgs = null;
        for (Method m : rec.scheduler.getClass().getMethods()) {
            if (!"triggerJob".equals(m.getName())) {
                continue;
            }
            Class<?>[] pts = m.getParameterTypes();
            if (pts.length == 1) {
                if (rec.jobKey == null || pts[0].isInstance(rec.jobKey) || pts[0] == Object.class) {
                    trigger = m;
                    callArgs = new Object[] {rec.jobKey != null ? rec.jobKey : rec.jobKeyString};
                    break;
                }
            } else if (pts.length == 2) {
                if (rec.jobKey == null || pts[0].isInstance(rec.jobKey) || pts[0] == Object.class) {
                    trigger = m;
                    callArgs = new Object[] {rec.jobKey != null ? rec.jobKey : rec.jobKeyString, null};
                    break;
                }
            }
        }
        if (trigger == null) {
            out.result = "incomplete";
            out.error = "scheduler has no reflective triggerJob method for " + rec.scheduler.getClass().getName();
            return out;
        }
        long before = completedJobs.get();
        try {
            trigger.invoke(rec.scheduler, callArgs);
        } catch (InvocationTargetException ite) {
            out.result = "failed";
            out.error = "triggerJob threw: " + ite.getCause();
            logEvent("quartz_trigger_error", mapOf("timer_id", rec.timerId, "error", out.error));
            return out;
        } catch (Throwable t) {
            out.result = "incomplete";
            out.error = "triggerJob reflection failed: " + t;
            logEvent("quartz_trigger_error", mapOf("timer_id", rec.timerId, "error", out.error));
            return out;
        }
        long deadline = System.currentTimeMillis() + cfg.ackTimeoutMs;
        synchronized (lock) {
            while (!stopped && !"incomplete".equals(phase)
                    && !(completedJobs.get() > before && activeJobs.get() == 0)) {
                long remain = deadline - System.currentTimeMillis();
                if (remain <= 0) {
                    out.result = "incomplete";
                    out.error = "quartz job did not complete within ack timeout";
                    return out;
                }
                try {
                    lock.wait(Math.min(remain, 25));
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    out.result = "incomplete";
                    out.error = "interrupted waiting for job completion";
                    return out;
                }
            }
            if ("incomplete".equals(phase)) {
                out.result = "incomplete";
                out.error = "slot aborted while waiting for job completion";
                return out;
            }
            if (completedJobs.get() <= before) {
                out.result = "incomplete";
                out.error = "quartz trigger returned without observable job completion";
                return out;
            }
        }
        out.result = "ok";
        return out;
    }

    void onJobRunShellStart(Object shell) {
        activeJobs.incrementAndGet();
        jobStartCount.incrementAndGet();
        logEvent("job_run_shell_start", mapOf("shell", String.valueOf(shell), "active_jobs", activeJobs.get()));
    }

    void onJobRunShellEnd(Object shell, boolean error) {
        int now = activeJobs.decrementAndGet();
        if (now < 0) {
            activeJobs.set(0);
            now = 0;
        }
        completedJobs.incrementAndGet();
        jobEndCount.incrementAndGet();
        logEvent("job_run_shell_end", mapOf("shell", String.valueOf(shell), "error", error, "active_jobs", now));
        synchronized (lock) {
            lock.notifyAll();
        }
    }

    void trackedTaskBegin(String name) {
        trackedTasks.incrementAndGet();
        logEvent("tracked_task_begin", mapOf("name", name, "count", trackedTasks.get()));
    }

    void trackedTaskEnd(String name) {
        int n = trackedTasks.decrementAndGet();
        if (n < 0) {
            trackedTasks.set(0);
        }
        logEvent("tracked_task_end", mapOf("name", name, "count", Math.max(0, n)));
        synchronized (lock) {
            lock.notifyAll();
        }
    }

    void onQuartzSchedulerCall(String method, Object receiver, Object[] args) {
        if (method == null) {
            return;
        }
        String lower = method.toLowerCase();
        logEvent("quartz_call", mapOf("method", method, "receiver", String.valueOf(receiver)));
        if (lower.contains("schedule") || lower.contains("reschedule")) {
            handleQuartzSchedule(method, receiver, args);
        } else if (lower.contains("unschedule") || lower.contains("delete")) {
            handleQuartzCancel(args);
        }
    }

    private void handleQuartzSchedule(String method, Object receiver, Object[] args) {
        if (args == null) {
            return;
        }
        Object trigger = null;
        Object jobDetail = null;
        for (Object a : args) {
            if (a == null) {
                continue;
            }
            if (trigger == null && (hasPublicMethod(a.getClass(), "getNextFireTime") || hasPublicMethod(a.getClass(), "getStartTime"))) {
                trigger = a;
            }
            if (jobDetail == null && hasPublicMethod(a.getClass(), "getKey") && a != trigger) {
                jobDetail = a;
            }
        }
        if (trigger == null) {
            logEvent("quartz_schedule_unmapped", mapOf("method", method, "reason", "no trigger arg"));
            return;
        }
        Date due = null;
        Object nf = invokeNoArg(trigger, "getNextFireTime");
        if (!(nf instanceof Date)) {
            nf = invokeNoArg(trigger, "getStartTime");
        }
        if (nf instanceof Date) {
            due = (Date) nf;
        }
        if (due == null) {
            logEvent("quartz_schedule_unmapped", mapOf("method", method, "reason", "trigger has no next fire time"));
            return;
        }
        String triggerKey = keyString(trigger, "trigger");
        String jobKeyString = "";
        Object jobKey = null;
        if (jobDetail != null) {
            jobKey = invokeNoArg(jobDetail, "getKey");
            jobKeyString = String.valueOf(jobKey);
        }
        if (jobKeyString.length() == 0 || "null".equals(jobKeyString)) {
            Object jk = invokeNoArg(trigger, "getJobKey");
            if (jk != null) {
                jobKey = jk;
                jobKeyString = String.valueOf(jk);
            }
        }
        String timerId = "quartz-" + safeId(triggerKey + "-" + jobKeyString);
        long dueMillis = due.getTime();
        synchronized (lock) {
            if (timers.containsKey(timerId)) {
                try {
                    client.cancelTimer(timerId, currentWakeToken, drainToken);
                    timerCancelCount.incrementAndGet();
                } catch (AuthorityClient.ApiError e) {
                    logEvent("quartz_reschedule_cancel_error", mapOf("code", e.code, "timer_id", timerId));
                }
                timers.remove(timerId);
            }
        }
        Map<String, Object> payload = new LinkedHashMap<String, Object>();
        payload.put("job_key", jobKeyString);
        payload.put("trigger_key", triggerKey);
        String wakeToken = inWake.get() != null && Boolean.TRUE.equals(inWake.get()) ? currentWakeToken : "";
        String drainT = "preparing".equals(phase) ? (currentSlotId.length() > 0 && !inWakeActive() ? drainToken : "") : "";
        try {
            String idem = timerId + "/" + dueMillis;
            Map<String, Object> resp = client.registerTimer(timerId, idem, "quartz", dueMillis,
                    "quartz-trigger", payload, wakeToken, drainT);
            @SuppressWarnings("unchecked")
            Map<String, Object> tv = resp.get("timer") instanceof Map
                    ? (Map<String, Object>) resp.get("timer") : resp;
            TimerRecord rec = new TimerRecord();
            rec.timerId = timerId;
            rec.idempotencyKey = idem;
            rec.ownerId = "quartz";
            rec.dueMillis = dueMillis;
            rec.leaseToken = string(tv.get("lease_token"));
            rec.drain = drainT.length() > 0;
            rec.scheduler = receiver;
            rec.jobKey = jobKey;
            rec.jobKeyString = jobKeyString;
            synchronized (lock) {
                timers.put(timerId, rec);
                if (Boolean.TRUE.equals(inWake.get())) {
                    List<String> casc = wakeCascades.get();
                    if (casc != null) {
                        casc.add(timerId);
                    }
                }
            }
            timerRegisterCount.incrementAndGet();
            logEvent("timer_register", mapOf("timer_id", timerId, "due_ms", dueMillis,
                    "job_key", jobKeyString, "wake_token", wakeToken.length() > 0, "drain", drainT.length() > 0));
        } catch (AuthorityClient.ApiError e) {
            protocolErrorCount.incrementAndGet();
            logEvent("timer_register_rejected", mapOf("timer_id", timerId, "due_ms", dueMillis,
                    "code", e.code, "message", e.getMessage()));
        }
    }

    private boolean inWakeActive() {
        return inWake.get() != null && Boolean.TRUE.equals(inWake.get());
    }

    private void handleQuartzCancel(Object[] args) {
        if (args == null) {
            return;
        }
        String key = "";
        for (Object a : args) {
            if (a != null) {
                key = String.valueOf(a);
                break;
            }
        }
        String safe = safeId(key);
        List<String> ids = new ArrayList<String>();
        synchronized (lock) {
            for (String id : new ArrayList<String>(timers.keySet())) {
                if (id.contains(safe)) {
                    ids.add(id);
                }
            }
        }
        for (String id : ids) {
            try {
                client.cancelTimer(id, currentWakeToken, "preparing".equals(phase) ? drainToken : "");
                timerCancelCount.incrementAndGet();
                logEvent("timer_cancel", mapOf("timer_id", id));
            } catch (AuthorityClient.ApiError e) {
                logEvent("timer_cancel_error", mapOf("timer_id", id, "code", e.code));
            }
            synchronized (lock) {
                timers.remove(id);
            }
        }
    }

    void virtualSleep(long millis) throws InterruptedException {
        if (millis <= 0) {
            return;
        }
        boolean inside = inWakeActive();
        waitStartCount.incrementAndGet();
        logEvent("wait_start", mapOf("kind", inside ? "real_sleep_in_wake" : "virtual_sleep", "ms", millis));
        try {
            if (inside || !cfg.virtualizeSleeps) {
                Thread.sleep(millis);
            } else {
                long deadline = virtualMillis + millis;
                synchronized (lock) {
                    while (!stopped && !"incomplete".equals(phase) && virtualMillis < deadline) {
                        lock.wait(20);
                    }
                }
            }
        } finally {
            waitEndCount.incrementAndGet();
            logEvent("wait_end", mapOf("kind", inside ? "real_sleep_in_wake" : "virtual_sleep", "ms", millis));
        }
    }

    void quartzWait(Object monitor, long timeoutMillis) throws InterruptedException {
        boolean inside = inWakeActive();
        waitStartCount.incrementAndGet();
        logEvent("wait_start", mapOf("kind", "quartz_wait", "ms", timeoutMillis, "inside_wake", inside));
        try {
            if (inside || !cfg.virtualizeSleeps || timeoutMillis <= 0) {
                if (timeoutMillis <= 0) {
                    monitor.wait(25);
                } else {
                    monitor.wait(timeoutMillis);
                }
            } else {
                long deadline = virtualMillis + timeoutMillis;
                while (!stopped && !"incomplete".equals(phase) && virtualMillis < deadline) {
                    monitor.wait(20);
                }
            }
        } finally {
            waitEndCount.incrementAndGet();
            logEvent("wait_end", mapOf("kind", "quartz_wait", "ms", timeoutMillis, "inside_wake", inside));
        }
    }

    private static String safeId(String s) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < s.length() && b.length() < 120; i++) {
            char c = s.charAt(i);
            if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.') {
                b.append(c);
            } else {
                b.append('_');
            }
        }
        if (b.length() == 0) {
            b.append("timer");
        }
        return b.toString();
    }

    private static boolean hasPublicMethod(Class<?> cls, String name) {
        try {
            cls.getMethod(name);
            return true;
        } catch (NoSuchMethodException e) {
            return false;
        }
    }

    private static Object invokeNoArg(Object target, String name) {
        try {
            Method m = target.getClass().getMethod(name);
            return m.invoke(target);
        } catch (Exception e) {
            return null;
        }
    }

    private static String keyString(Object trigger, String fallback) {
        Object k = invokeNoArg(trigger, "getKey");
        if (k != null) {
            return String.valueOf(k);
        }
        return fallback + "-" + Integer.toHexString(System.identityHashCode(trigger));
    }

    void logEvent(String type, Map<String, Object> detail) {
        Map<String, Object> rec = new LinkedHashMap<String, Object>();
        rec.put("type", type);
        rec.put("real_time_ms", System.currentTimeMillis());
        rec.put("virtual_time_ms", virtualMillis);
        rec.put("virtual_time", AuthorityClient.formatTime(virtualMillis));
        rec.put("detail", detail != null ? detail : new LinkedHashMap<String, Object>());
        if (eventLog != null) {
            synchronized (EVENT_LOG_LOCK) {
                eventLog.println(Json.stringify(rec));
                eventLog.flush();
            }
        }
    }

    String metricsJson() {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        m.put("attach_count", attachCount.get());
        m.put("slot_count", slotCount.get());
        m.put("wake_execution_count", wakeExecutionCount.get());
        m.put("duplicate_wake_count", duplicateWakeCount.get());
        m.put("duplicate_ack_count", duplicateAckCount.get());
        m.put("timer_register_count", timerRegisterCount.get());
        m.put("timer_cancel_count", timerCancelCount.get());
        m.put("job_start_count", jobStartCount.get());
        m.put("job_end_count", jobEndCount.get());
        m.put("active_jobs", activeJobs.get());
        m.put("completed_jobs", completedJobs.get());
        m.put("tracked_tasks", trackedTasks.get());
        m.put("wait_start_count", waitStartCount.get());
        m.put("wait_end_count", waitEndCount.get());
        m.put("protocol_error_count", protocolErrorCount.get());
        m.put("reconnect_count", reconnectCount.get());
        m.put("virtual_time_ms", virtualMillis);
        m.put("phase", phase);
        m.put("abort_code", abortCode);
        return Json.stringify(m);
    }

    private void writeMetricsFile() {
        if (cfg.metricsPath == null || cfg.metricsPath.length() == 0) {
            return;
        }
        try {
            PrintWriter pw = new PrintWriter(new FileWriter(cfg.metricsPath, false));
            pw.println(metricsJson());
            pw.close();
        } catch (Exception e) {
            System.err.println("[vt-agent] cannot write metrics file: " + e);
        }
    }

    private void closeLog() {
        if (eventLog != null) {
            synchronized (EVENT_LOG_LOCK) {
                eventLog.flush();
                eventLog.close();
            }
        }
    }

    static String string(Object o) {
        return o == null ? "" : String.valueOf(o);
    }

    static Map<String, Object> mapOf(Object... kv) {
        Map<String, Object> m = new LinkedHashMap<String, Object>();
        for (int i = 0; i + 1 < kv.length; i += 2) {
            m.put(String.valueOf(kv[i]), kv[i + 1]);
        }
        return m;
    }
}
