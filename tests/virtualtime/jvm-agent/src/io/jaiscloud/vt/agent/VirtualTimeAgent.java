package io.jaiscloud.vt.agent;

import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.security.ProtectionDomain;
import java.util.HashSet;
import java.util.Set;

/**
 * Test-only mock JVM instrumentation agent for the initial virtual-time
 * contract check. It is NOT the production runtime adapter and does not own the
 * virtual-time protocol.
 */
public final class VirtualTimeAgent {
    private static final Object HOOK_LOCK = new Object();
    private static final Set<String> REQUIRED = new HashSet<String>();
    private static final Set<String> HOOKED = new HashSet<String>();
    private static AgentConfig config;
    private static ClassRewrite rewriter;

    private VirtualTimeAgent() {
    }

    public static void premain(String args, Instrumentation inst) {
        try {
            AgentConfig cfg = AgentConfig.fromEnvironment();
            cfg.validateForStrictStart();
            config = cfg;
            rewriter = new ClassRewrite(cfg);
            for (String rc : cfg.requiredClasses) {
                REQUIRED.add(ClassRewrite.internalName(rc));
            }
            AgentRuntime runtime = new AgentRuntime(cfg);
            runtime.start();
            VirtualTimeBridge.setRuntime(runtime);
            inst.addTransformer(new Transformer(), false);
            System.err.println("[vt-agent] test-only mock agent attached to " + cfg.endpoint + " world="
                    + cfg.worldId + " participant=" + cfg.participantId + " protocol="
                    + AuthorityClient.PROTOCOL_VERSION + " strict=" + cfg.strict);
            startWatchdog(cfg);
        } catch (Throwable t) {
            System.err.println("[vt-agent] FAIL-FAST during premain: " + t);
            t.printStackTrace(System.err);
            System.err.flush();
            Runtime.getRuntime().halt(2);
        }
    }

    private static void startWatchdog(final AgentConfig cfg) {
        Thread t = new Thread(new Runnable() {
            public void run() {
                long deadline = System.currentTimeMillis() + cfg.startupTimeoutMs;
                synchronized (HOOK_LOCK) {
                    while (true) {
                        boolean all = true;
                        StringBuilder missing = new StringBuilder();
                        for (String r : REQUIRED) {
                            if (!HOOKED.contains(r)) {
                                all = false;
                                if (missing.length() > 0) {
                                    missing.append(',');
                                }
                                missing.append(r);
                            }
                        }
                        if (all) {
                            return;
                        }
                        long remain = deadline - System.currentTimeMillis();
                        if (remain <= 0) {
                            if (cfg.strict) {
                                AgentRuntime.failFast("instrumentation did not apply to required classes within "
                                        + cfg.startupTimeoutMs + "ms: " + missing);
                            }
                            return;
                        }
                        try {
                            HOOK_LOCK.wait(Math.min(remain, 100));
                        } catch (InterruptedException e) {
                            return;
                        }
                    }
                }
            }
        }, "vt-agent-instrumentation-watchdog");
        t.setDaemon(true);
        t.start();
    }

    private static final class Transformer implements ClassFileTransformer {
        @Override
        public byte[] transform(ClassLoader loader, String className, Class<?> classBeingRedefined,
                                ProtectionDomain protectionDomain, byte[] classfileBuffer) {
            if (className == null || rewriter == null) {
                return null;
            }
            try {
                ClassRewrite.Result result = rewriter.transform(classfileBuffer, className);
                boolean required = REQUIRED.contains(className);
                if (required) {
                    if (result == null || result.bytes == null || result.hooks == 0) {
                        AgentRuntime.failFast("required class " + className
                                + " loaded but instrumentation did not apply (hooks=0)");
                        return null;
                    }
                    synchronized (HOOK_LOCK) {
                        HOOKED.add(className);
                        HOOK_LOCK.notifyAll();
                    }
                }
                if (result != null && result.bytes != null) {
                    return result.bytes;
                }
                return null;
            } catch (Throwable t) {
                if (REQUIRED.contains(className) || (config != null && config.strict && isHookTarget(className))) {
                    AgentRuntime.failFast("bytecode instrumentation failed for " + className + ": " + t);
                    return null;
                }
                System.err.println("[vt-agent] warning: skipped instrumentation for " + className + ": " + t);
                return null;
            }
        }
    }

    private static boolean isHookTarget(String internalName) {
        if (config == null) {
            return false;
        }
        for (String p : config.hookPrefixList()) {
            if (internalName.startsWith(p)) {
                return true;
            }
        }
        for (String s : config.schedulerClasses) {
            if (internalName.equals(ClassRewrite.internalName(s))) {
                return true;
            }
        }
        return internalName.equals(ClassRewrite.internalName(config.jobRunShellClass));
    }
}
