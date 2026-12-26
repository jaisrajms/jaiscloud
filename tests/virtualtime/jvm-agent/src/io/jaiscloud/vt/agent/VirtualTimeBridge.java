package io.jaiscloud.vt.agent;

import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Calendar;
import java.util.Date;
import java.util.TimeZone;

/**
 * Bytecode call-site bridge for the test-only mock JVM agent.
 *
 * Instrumented application classes call these static methods instead of JDK
 * clock/wait/lifecycle methods. The bridge is intentionally tiny and depends
 * only on java.base so transformed classes can resolve it.
 */
public final class VirtualTimeBridge {
    private static volatile AgentRuntime runtime;

    private VirtualTimeBridge() {
    }

    static void setRuntime(AgentRuntime rt) {
        runtime = rt;
    }

    static AgentRuntime runtime() {
        return runtime;
    }

    public static long currentTimeMillis() {
        AgentRuntime rt = runtime;
        return rt != null ? rt.virtualNowMillis() : System.currentTimeMillis();
    }

    public static long nanoTime() {
        AgentRuntime rt = runtime;
        if (rt == null) {
            return System.nanoTime();
        }
        return rt.virtualNowMillis() * 1000000L;
    }

    public static Instant instantNow() {
        return Instant.ofEpochMilli(currentTimeMillis());
    }

    public static LocalDateTime localDateTimeNow() {
        return LocalDateTime.ofInstant(instantNow(), ZoneId.systemDefault());
    }

    public static LocalDate localDateNow() {
        return localDateTimeNow().toLocalDate();
    }

    public static LocalTime localTimeNow() {
        return localDateTimeNow().toLocalTime();
    }

    public static ZonedDateTime zonedDateTimeNow() {
        return ZonedDateTime.ofInstant(instantNow(), ZoneId.systemDefault());
    }

    public static OffsetDateTime offsetDateTimeNow() {
        return OffsetDateTime.ofInstant(instantNow(), ZoneId.systemDefault());
    }

    public static Clock systemUTC() {
        return new VirtualClock(ZoneOffset.UTC);
    }

    public static Clock systemDefaultZone() {
        return new VirtualClock(ZoneId.systemDefault());
    }

    public static Clock system(ZoneId zone) {
        return new VirtualClock(zone);
    }

    public static Date nowDate() {
        return new Date(currentTimeMillis());
    }

    public static Calendar calendarInstance() {
        Calendar c = Calendar.getInstance(TimeZone.getDefault());
        c.setTimeInMillis(currentTimeMillis());
        return c;
    }

    public static void sleep(long millis) throws InterruptedException {
        AgentRuntime rt = runtime;
        if (rt == null) {
            Thread.sleep(millis);
            return;
        }
        rt.virtualSleep(millis);
    }

    public static void sleep(long millis, int nanos) throws InterruptedException {
        sleep(millis + (nanos > 0 ? 1 : 0));
    }

    public static void quartzWait(Object monitor, long timeoutMillis) throws InterruptedException {
        AgentRuntime rt = runtime;
        if (rt == null) {
            monitor.wait(timeoutMillis);
            return;
        }
        rt.quartzWait(monitor, timeoutMillis);
    }

    public static void quartzWait(Object monitor) throws InterruptedException {
        AgentRuntime rt = runtime;
        if (rt == null) {
            monitor.wait();
            return;
        }
        rt.quartzWait(monitor, 0);
    }

    public static void quartzWait(Object monitor, long timeoutMillis, int nanos) throws InterruptedException {
        quartzWait(monitor, timeoutMillis + (nanos > 0 ? 1 : 0));
    }

    public static void onJobRunShellStart(Object shell) {
        AgentRuntime rt = runtime;
        if (rt != null) {
            rt.onJobRunShellStart(shell);
        }
    }

    public static void onJobRunShellEnd(Object shell, boolean error) {
        AgentRuntime rt = runtime;
        if (rt != null) {
            rt.onJobRunShellEnd(shell, error);
        }
    }

    public static void onQuartzSchedulerCall(String method, Object receiver, Object[] args) {
        AgentRuntime rt = runtime;
        if (rt != null) {
            rt.onQuartzSchedulerCall(method, receiver, args);
        }
    }

    public static void trackTaskBegin(String name) {
        AgentRuntime rt = runtime;
        if (rt != null) {
            rt.trackedTaskBegin(name);
        }
    }

    public static void trackTaskEnd(String name) {
        AgentRuntime rt = runtime;
        if (rt != null) {
            rt.trackedTaskEnd(name);
        }
    }

    public static String metricsJson() {
        AgentRuntime rt = runtime;
        return rt != null ? rt.metricsJson() : "{}";
    }

    private static final class VirtualClock extends Clock {
        private final ZoneId zone;

        VirtualClock(ZoneId zone) {
            this.zone = zone;
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new VirtualClock(zone);
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(currentTimeMillis());
        }
    }
}
