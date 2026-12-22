package vt.smoke.hook;

/** Synthetic trigger-target fixture for the test-only mock agent smoke check. */
public final class SmokeJobDetail {
    private final String key;

    public SmokeJobDetail(String key) {
        this.key = key;
    }

    public String getKey() {
        return key;
    }
}
