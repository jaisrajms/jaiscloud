package vt.smoke;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.time.Instant;
import java.util.Date;

import vt.smoke.hook.SmokeJobDetail;
import vt.smoke.hook.SmokeScheduler;
import vt.smoke.hook.SmokeTrigger;

/**
 * Synthetic pre-existing-service-like smoke fixture used only to exercise the
 * test-only mock JVM agent contract. It is not a Quartz replacement and is not
 * the production Quartz microservice.
 */
public final class SmokeMain {
    private static long envLong(String name, long def) {
        String v = System.getenv(name);
        if (v == null || v.length() == 0) {
            return def;
        }
        try {
            return Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    private static boolean envBool(String name) {
        String v = System.getenv(name);
        return v != null && ("1".equals(v) || "true".equalsIgnoreCase(v));
    }

    private static int countJobLines(String path) {
        if (path == null || path.length() == 0) {
            return 0;
        }
        File f = new File(path);
        if (!f.exists()) {
            return 0;
        }
        int n = 0;
        try {
            BufferedReader br = new BufferedReader(new FileReader(f));
            String line;
            while ((line = br.readLine()) != null) {
                if (line.startsWith("JOB_EXEC")) {
                    n++;
                }
            }
            br.close();
        } catch (Exception e) {
            return 0;
        }
        return n;
    }

    public static void main(String[] args) throws Exception {
        String out = System.getenv("VT_SMOKE_OUT");
        long dueOffset = envLong("VT_SMOKE_DUE_OFFSET_MS", 3600000L);
        long waitMs = envLong("VT_SMOKE_WAIT_MS", 20000L);
        boolean localDriver = envBool("VT_SMOKE_LOCAL_DRIVER");

        // Force required lifecycle class loading near startup so strict
        // instrumentation fail-fast observes it.
        Class.forName("vt.smoke.hook.SmokeJobRunShell");
        long start = System.currentTimeMillis();
        long startInstant = Instant.now().toEpochMilli();
        System.out.println("SMOKE_START current_ms=" + start + " instant_ms=" + startInstant
                + " local_driver=" + localDriver);
        System.out.flush();

        SmokeScheduler scheduler = new SmokeScheduler();
        final SmokeJobDetail job = new SmokeJobDetail("job-1");
        final long due = start + dueOffset;
        SmokeTrigger trigger = new SmokeTrigger("trigger-1", new Date(due));
        scheduler.scheduleJob(job, trigger);
        System.out.println("SMOKE_SCHEDULED due_ms=" + due + " now_ms=" + System.currentTimeMillis());
        System.out.flush();

        final SmokeScheduler fscheduler = scheduler;
        if (localDriver) {
            Thread driver = new Thread(new Runnable() {
                public void run() {
                    try {
                        while (System.currentTimeMillis() < due) {
                            Thread.sleep(20);
                        }
                        fscheduler.triggerJob("job-1");
                    } catch (Exception e) {
                        System.err.println("local driver failed: " + e);
                    }
                }
            }, "smoke-local-driver");
            driver.setDaemon(true);
            driver.start();
        }

        long deadlineNanos = System.nanoTime() + waitMs * 1000000L;
        while (System.nanoTime() < deadlineNanos) {
            if (countJobLines(out) >= 1) {
                System.out.println("SMOKE_DONE job_lines=" + countJobLines(out)
                        + " now_ms=" + System.currentTimeMillis());
                System.out.flush();
                return;
            }
            Thread.sleep(50);
        }
        System.out.println("SMOKE_TIMEOUT job_lines=" + countJobLines(out)
                + " now_ms=" + System.currentTimeMillis());
        System.out.flush();
        System.exit(1);
    }
}
