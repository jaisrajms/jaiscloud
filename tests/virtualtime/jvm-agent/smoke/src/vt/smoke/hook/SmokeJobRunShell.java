package vt.smoke.hook;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.util.Date;

/** Synthetic JobRunShell-like fixture; the agent injects lifecycle hooks into run(). */
public final class SmokeJobRunShell {
    private final String jobKey;

    public SmokeJobRunShell(String jobKey) {
        this.jobKey = jobKey;
    }

    public void run() {
        long current = System.currentTimeMillis();
        long instant = java.time.Instant.now().toEpochMilli();
        long date = new Date().getTime();
        long local = java.time.ZonedDateTime.now().toInstant().toEpochMilli();
        java.time.LocalDate.now(); // exercises another rewritten clock call site
        java.time.LocalTime.now();
        String line = "JOB_EXEC job=" + jobKey + " current_ms=" + current + " instant_ms=" + instant
                + " date_ms=" + date + " local_ms=" + local;
        System.out.println(line);
        System.out.flush();
        String out = System.getenv("VT_SMOKE_OUT");
        if (out != null && out.length() > 0) {
            try {
                PrintWriter pw = new PrintWriter(new FileWriter(out, true));
                pw.println(line);
                pw.close();
            } catch (Exception e) {
                System.err.println("smoke out write failed: " + e);
            }
        }
    }
}
