package io.jaiscloud.vt.agent;

import java.util.ArrayList;
import java.util.List;

/** Configuration for the test-only mock JVM instrumentation agent. */
final class AgentConfig {
    String endpoint = "";
    String worldId = "";
    String participantId = "";
    String token = "";
    boolean strict = true;
    boolean virtualizeNanoTime = false;
    boolean virtualizeSleeps = true;
    long startupTimeoutMs = 15000;
    long ackTimeoutMs = 15000;
    long reconnectBaseMs = 250;
    long reconnectCapMs = 2000;
    int reconnectAttempts = 8;
    String eventLogPath = "";
    String metricsPath = "";
    String hookPrefixes = "org/quartz/";
    String jobRunShellClass = "org.quartz.core.JobRunShell";
    final List<String> schedulerClasses = new ArrayList<String>();
    final List<String> requiredClasses = new ArrayList<String>();

    static AgentConfig fromEnvironment() {
        AgentConfig c = new AgentConfig();
        c.endpoint = value("VT_AGENT_ENDPOINT", "vt.agent.endpoint", "");
        c.worldId = value("VT_AGENT_WORLD", "vt.agent.world", "");
        c.participantId = value("VT_AGENT_PARTICIPANT", "vt.agent.participant", "");
        c.token = value("VT_AGENT_TOKEN", "vt.agent.token", "");
        c.strict = boolValue("VT_AGENT_STRICT", "vt.agent.strict", true);
        c.virtualizeNanoTime = boolValue("VT_AGENT_VIRTUALIZE_NANOTIME", "vt.agent.virtualizeNanoTime", false);
        c.virtualizeSleeps = boolValue("VT_AGENT_VIRTUALIZE_SLEEPS", "vt.agent.virtualizeSleeps", true);
        c.startupTimeoutMs = longValue("VT_AGENT_STARTUP_TIMEOUT_MS", "vt.agent.startupTimeoutMs", 15000);
        c.ackTimeoutMs = longValue("VT_AGENT_ACK_TIMEOUT_MS", "vt.agent.ackTimeoutMs", 15000);
        c.reconnectBaseMs = longValue("VT_AGENT_RECONNECT_BASE_MS", "vt.agent.reconnectBaseMs", 250);
        c.reconnectCapMs = longValue("VT_AGENT_RECONNECT_CAP_MS", "vt.agent.reconnectCapMs", 2000);
        c.reconnectAttempts = (int) longValue("VT_AGENT_RECONNECT_ATTEMPTS", "vt.agent.reconnectAttempts", 8);
        c.eventLogPath = value("VT_AGENT_EVENT_LOG", "vt.agent.eventLog", "");
        c.metricsPath = value("VT_AGENT_METRICS_FILE", "vt.agent.metricsFile", "");
        c.hookPrefixes = value("VT_AGENT_HOOK_PREFIXES", "vt.agent.hookPrefixes", "org/quartz/");
        c.jobRunShellClass = value("VT_AGENT_JOBRUN_CLASS", "vt.agent.jobRunShellClass", "org.quartz.core.JobRunShell");
        String sched = value("VT_AGENT_SCHEDULER_CLASSES", "vt.agent.schedulerClasses",
                "org.quartz.core.QuartzScheduler,org.quartz.impl.StdScheduler");
        for (String s : sched.split(",")) {
            if (s.trim().length() > 0) {
                c.schedulerClasses.add(s.trim());
            }
        }
        String req = value("VT_AGENT_REQUIRED_CLASSES", "vt.agent.requiredClasses",
                "org.quartz.core.QuartzScheduler,org.quartz.core.JobRunShell");
        for (String s : req.split(",")) {
            if (s.trim().length() > 0) {
                c.requiredClasses.add(s.trim());
            }
        }
        return c;
    }

    private static String value(String env, String prop, String def) {
        String v = System.getProperty(prop);
        if (v == null || v.length() == 0) {
            v = System.getenv(env);
        }
        if (v == null || v.length() == 0) {
            return def;
        }
        return v;
    }

    private static boolean boolValue(String env, String prop, boolean def) {
        String v = value(env, prop, def ? "true" : "false");
        return "true".equalsIgnoreCase(v) || "1".equals(v) || "yes".equalsIgnoreCase(v);
    }

    private static long longValue(String env, String prop, long def) {
        String v = value(env, prop, Long.toString(def));
        try {
            return Long.parseLong(v.trim());
        } catch (NumberFormatException e) {
            return def;
        }
    }

    List<String> hookPrefixList() {
        List<String> out = new ArrayList<String>();
        for (String p : hookPrefixes.split(",")) {
            String t = p.trim();
            if (t.length() > 0) {
                if (t.indexOf('.') >= 0) {
                    t = t.replace('.', '/');
                }
                out.add(t);
            }
        }
        return out;
    }

    void validateForStrictStart() {
        if (endpoint.length() == 0 || worldId.length() == 0 || participantId.length() == 0 || token.length() == 0) {
            throw new IllegalStateException(
                    "VT_AGENT_ENDPOINT, VT_AGENT_WORLD, VT_AGENT_PARTICIPANT, and VT_AGENT_TOKEN are required for the mock JVM agent");
        }
    }
}
