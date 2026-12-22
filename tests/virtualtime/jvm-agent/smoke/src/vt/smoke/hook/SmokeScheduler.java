package vt.smoke.hook;

import java.util.HashMap;
import java.util.Map;

/** Synthetic Scheduler-like fixture; any service source is not modified by the agent. */
public final class SmokeScheduler {
    private final Map<String, String> jobKeys = new HashMap<String, String>();

    public Object scheduleJob(Object jobDetail, Object trigger) {
        Object key = null;
        try {
            key = jobDetail.getClass().getMethod("getKey").invoke(jobDetail);
        } catch (Exception e) {
            key = "unknown";
        }
        jobKeys.put(String.valueOf(key), String.valueOf(key));
        return trigger;
    }

    public void triggerJob(Object jobKey) {
        new SmokeJobRunShell(String.valueOf(jobKey)).run();
    }

    public void rescheduleJob(Object triggerKey, Object trigger) {
        // The synthetic fixture has no persistent state to update.
    }
}
