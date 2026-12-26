package vt.smoke.hook;

import java.util.Date;

/** Synthetic Quartz Trigger-like fixture for the test-only mock agent smoke check. */
public final class SmokeTrigger {
    private final String key;
    private final Date nextFireTime;

    public SmokeTrigger(String key, Date nextFireTime) {
        this.key = key;
        this.nextFireTime = nextFireTime;
    }

    public String getKey() {
        return key;
    }

    public Date getNextFireTime() {
        return nextFireTime;
    }
}
