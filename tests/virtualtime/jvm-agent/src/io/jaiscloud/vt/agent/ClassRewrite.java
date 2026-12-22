package io.jaiscloud.vt.agent;

import java.util.List;
import java.util.Map;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.tree.AbstractInsnNode;
import org.objectweb.asm.tree.ClassNode;
import org.objectweb.asm.tree.InsnList;
import org.objectweb.asm.tree.InsnNode;
import org.objectweb.asm.tree.IntInsnNode;
import org.objectweb.asm.tree.JumpInsnNode;
import org.objectweb.asm.tree.LabelNode;
import org.objectweb.asm.tree.LdcInsnNode;
import org.objectweb.asm.tree.MethodInsnNode;
import org.objectweb.asm.tree.MethodNode;
import org.objectweb.asm.tree.TypeInsnNode;
import org.objectweb.asm.tree.VarInsnNode;

/** ASM-tree bytecode instrumentation for the test-only mock JVM agent. */
final class ClassRewrite {
    static final String BRIDGE = "io/jaiscloud/vt/agent/VirtualTimeBridge";

    static final class Result {
        byte[] bytes;
        int hooks;
    }

    private final AgentConfig cfg;
    private final List<String> hookPrefixes;
    private final String jobRunShellInternal;
    private final List<String> schedulerInternals;

    ClassRewrite(AgentConfig cfg) {
        this.cfg = cfg;
        this.hookPrefixes = cfg.hookPrefixList();
        this.jobRunShellInternal = internalName(cfg.jobRunShellClass);
        this.schedulerInternals = new java.util.ArrayList<String>();
        for (String s : cfg.schedulerClasses) {
            schedulerInternals.add(internalName(s));
        }
    }

    static String internalName(String className) {
        return className.replace('.', '/').replace('\\', '/');
    }

    boolean isExcluded(String internalName) {
        if (internalName == null) {
            return true;
        }
        String[] excluded = {"java/", "javax/", "jdk/", "sun/", "com/sun/", "org/objectweb/asm/", "io/jaiscloud/vt/agent/"};
        for (String p : excluded) {
            if (internalName.startsWith(p)) {
                return true;
            }
        }
        return false;
    }

    private boolean hookPrefixMatches(String internalName) {
        for (String p : hookPrefixes) {
            if (internalName.startsWith(p)) {
                return true;
            }
        }
        return false;
    }

    private boolean isSchedulerClass(String internalName) {
        return schedulerInternals.contains(internalName);
    }

    Result transform(byte[] original, String internalName) {
        if (internalName == null) {
            internalName = new ClassReader(original).getClassName();
        }
        if (isExcluded(internalName)) {
            return null;
        }
        Result result = new Result();
        try {
            ClassNode cn = new ClassNode();
            new ClassReader(original).accept(cn, 0);
            int hooks = 0;
            boolean waitPrefix = hookPrefixMatches(internalName);
            boolean scheduler = isSchedulerClass(internalName);
            boolean jobShell = internalName.equals(jobRunShellInternal);
            for (MethodNode mn : cn.methods) {
                hooks += rewriteTimeCalls(mn, waitPrefix);
                if (jobShell && "run".equals(mn.name) && "()V".equals(mn.desc)) {
                    if (addJobRunShellHooks(mn)) {
                        hooks++;
                    }
                }
                if (scheduler && isSchedulerHookMethod(mn.name) && (mn.access & Opcodes.ACC_ABSTRACT) == 0) {
                    if (addSchedulerCallHook(mn)) {
                        hooks++;
                    }
                }
            }
            if (hooks == 0) {
                result.hooks = 0;
                return result;
            }
            ClassWriter cw = new ClassWriter(ClassWriter.COMPUTE_MAXS);
            cn.accept(cw);
            result.bytes = cw.toByteArray();
            result.hooks = hooks;
            return result;
        } catch (Throwable t) {
            throw new IllegalStateException("failed to rewrite " + internalName + ": " + t, t);
        }
    }

    private static boolean isSchedulerHookMethod(String name) {
        return name.startsWith("scheduleJob") || name.startsWith("rescheduleJob")
                || name.startsWith("unscheduleJob") || name.startsWith("deleteJob")
                || name.startsWith("triggerJob") || name.equals("start") || name.equals("standby")
                || name.equals("shutdown");
    }

    private int rewriteTimeCalls(MethodNode mn, boolean waitPrefix) {
        int hooks = 0;
        for (AbstractInsnNode insn = mn.instructions.getFirst(); insn != null; ) {
            AbstractInsnNode next = insn.getNext();
            if (insn instanceof MethodInsnNode) {
                MethodInsnNode mi = (MethodInsnNode) insn;
                if (rewriteMethodCall(mi, waitPrefix)) {
                    hooks++;
                }
            } else if (insn.getOpcode() == Opcodes.NEW && insn instanceof TypeInsnNode) {
                TypeInsnNode ti = (TypeInsnNode) insn;
                if ("java/util/Date".equals(ti.desc) && ti.getNext() != null && ti.getNext().getOpcode() == Opcodes.DUP) {
                    AbstractInsnNode third = ti.getNext().getNext();
                    if (third instanceof MethodInsnNode) {
                        MethodInsnNode mi = (MethodInsnNode) third;
                        if (mi.getOpcode() == Opcodes.INVOKESPECIAL && "java/util/Date".equals(mi.owner)
                                && "<init>".equals(mi.name) && "()V".equals(mi.desc)) {
                            AbstractInsnNode after = third.getNext();
                            MethodInsnNode call = new MethodInsnNode(Opcodes.INVOKESTATIC, BRIDGE,
                                    "nowDate", "()Ljava/util/Date;", false);
                            mn.instructions.insertBefore(ti, call);
                            mn.instructions.remove(ti);
                            mn.instructions.remove(third.getPrevious()); // DUP
                            mn.instructions.remove(third);
                            hooks++;
                            next = after;
                        }
                    }
                }
            }
            insn = next;
        }
        return hooks;
    }

    private boolean rewriteMethodCall(MethodInsnNode mi, boolean waitPrefix) {
        if ("java/lang/System".equals(mi.owner) && "currentTimeMillis".equals(mi.name)
                && "()J".equals(mi.desc)) {
            replaceCall(mi, "currentTimeMillis", "()J");
            return true;
        }
        if ("java/lang/System".equals(mi.owner) && "nanoTime".equals(mi.name)
                && "()J".equals(mi.desc) && cfg.virtualizeNanoTime) {
            replaceCall(mi, "nanoTime", "()J");
            return true;
        }
        if ("java/time/Instant".equals(mi.owner) && "now".equals(mi.name)
                && "()Ljava/time/Instant;".equals(mi.desc)) {
            replaceCall(mi, "instantNow", mi.desc);
            return true;
        }
        if ("java/time/LocalDateTime".equals(mi.owner) && "now".equals(mi.name)
                && "()Ljava/time/LocalDateTime;".equals(mi.desc)) {
            replaceCall(mi, "localDateTimeNow", mi.desc);
            return true;
        }
        if ("java/time/LocalDate".equals(mi.owner) && "now".equals(mi.name)
                && "()Ljava/time/LocalDate;".equals(mi.desc)) {
            replaceCall(mi, "localDateNow", mi.desc);
            return true;
        }
        if ("java/time/LocalTime".equals(mi.owner) && "now".equals(mi.name)
                && "()Ljava/time/LocalTime;".equals(mi.desc)) {
            replaceCall(mi, "localTimeNow", mi.desc);
            return true;
        }
        if ("java/time/ZonedDateTime".equals(mi.owner) && "now".equals(mi.name)
                && "()Ljava/time/ZonedDateTime;".equals(mi.desc)) {
            replaceCall(mi, "zonedDateTimeNow", mi.desc);
            return true;
        }
        if ("java/time/OffsetDateTime".equals(mi.owner) && "now".equals(mi.name)
                && "()Ljava/time/OffsetDateTime;".equals(mi.desc)) {
            replaceCall(mi, "offsetDateTimeNow", mi.desc);
            return true;
        }
        if ("java/time/Clock".equals(mi.owner)) {
            if ("systemUTC".equals(mi.name) && "()Ljava/time/Clock;".equals(mi.desc)) {
                replaceCall(mi, "systemUTC", mi.desc);
                return true;
            }
            if ("systemDefaultZone".equals(mi.name) && "()Ljava/time/Clock;".equals(mi.desc)) {
                replaceCall(mi, "systemDefaultZone", mi.desc);
                return true;
            }
            if ("system".equals(mi.name) && "(Ljava/time/ZoneId;)Ljava/time/Clock;".equals(mi.desc)) {
                replaceCall(mi, "system", mi.desc);
                return true;
            }
        }
        if ("java/util/Calendar".equals(mi.owner) && "getInstance".equals(mi.name)
                && "()Ljava/util/Calendar;".equals(mi.desc)) {
            replaceCall(mi, "calendarInstance", mi.desc);
            return true;
        }
        if (waitPrefix) {
            if ("java/lang/Thread".equals(mi.owner) && "sleep".equals(mi.name)
                    && mi.getOpcode() == Opcodes.INVOKESTATIC) {
                if ("(J)V".equals(mi.desc)) {
                    replaceCall(mi, "sleep", "(J)V");
                    return true;
                }
                if ("(JI)V".equals(mi.desc)) {
                    replaceCall(mi, "sleep", "(JI)V");
                    return true;
                }
            }
            if ("java/lang/Object".equals(mi.owner) && "wait".equals(mi.name)) {
                if ("()V".equals(mi.desc)) {
                    replaceCall(mi, "quartzWait", "(Ljava/lang/Object;)V");
                    return true;
                }
                if ("(J)V".equals(mi.desc)) {
                    replaceCall(mi, "quartzWait", "(Ljava/lang/Object;J)V");
                    return true;
                }
                if ("(JI)V".equals(mi.desc)) {
                    replaceCall(mi, "quartzWait", "(Ljava/lang/Object;JI)V");
                    return true;
                }
            }
        }
        return false;
    }

    private static void replaceCall(MethodInsnNode mi, String name, String desc) {
        mi.setOpcode(Opcodes.INVOKESTATIC);
        mi.owner = BRIDGE;
        mi.name = name;
        mi.desc = desc;
        mi.itf = false;
    }

    private boolean addJobRunShellHooks(MethodNode mn) {
        InsnList entry = new InsnList();
        entry.add(new VarInsnNode(Opcodes.ALOAD, 0));
        entry.add(new MethodInsnNode(Opcodes.INVOKESTATIC, BRIDGE, "onJobRunShellStart",
                "(Ljava/lang/Object;)V", false));
        mn.instructions.insert(entry);
        int count = 0;
        for (AbstractInsnNode insn = mn.instructions.getFirst(); insn != null; insn = insn.getNext()) {
            int op = insn.getOpcode();
            if (op == Opcodes.RETURN || op == Opcodes.ATHROW || (op >= Opcodes.IRETURN && op <= Opcodes.ARETURN)) {
                InsnList exit = new InsnList();
                exit.add(new VarInsnNode(Opcodes.ALOAD, 0));
                exit.add(new InsnNode(op == Opcodes.ATHROW ? Opcodes.ICONST_1 : Opcodes.ICONST_0));
                exit.add(new MethodInsnNode(Opcodes.INVOKESTATIC, BRIDGE, "onJobRunShellEnd",
                        "(Ljava/lang/Object;Z)V", false));
                mn.instructions.insertBefore(insn, exit);
                count++;
            }
        }
        return count > 0;
    }

    private boolean addSchedulerCallHook(MethodNode mn) {
        String methodName = mn.name;
        boolean isStatic = (mn.access & Opcodes.ACC_STATIC) != 0;
        Type[] argTypes = Type.getArgumentTypes(mn.desc);
        int count = 0;
        for (AbstractInsnNode insn = mn.instructions.getFirst(); insn != null; insn = insn.getNext()) {
            int op = insn.getOpcode();
            if (op == Opcodes.RETURN || op == Opcodes.ATHROW || (op >= Opcodes.IRETURN && op <= Opcodes.ARETURN)) {
                InsnList exit = new InsnList();
                exit.add(new LdcInsnNode(methodName));
                if (isStatic) {
                    exit.add(new InsnNode(Opcodes.ACONST_NULL));
                } else {
                    exit.add(new VarInsnNode(Opcodes.ALOAD, 0));
                }
                exit.add(new IntInsnNode(Opcodes.BIPUSH, argTypes.length));
                exit.add(new TypeInsnNode(Opcodes.ANEWARRAY, "java/lang/Object"));
                int local = isStatic ? 0 : 1;
                for (int i = 0; i < argTypes.length; i++) {
                    Type t = argTypes[i];
                    exit.add(new InsnNode(Opcodes.DUP));
                    exit.add(new IntInsnNode(Opcodes.BIPUSH, i));
                    exit.add(new VarInsnNode(t.getOpcode(Opcodes.ILOAD), local));
                    box(exit, t);
                    exit.add(new InsnNode(Opcodes.AASTORE));
                    local += t.getSize();
                }
                exit.add(new MethodInsnNode(Opcodes.INVOKESTATIC, BRIDGE, "onQuartzSchedulerCall",
                        "(Ljava/lang/String;Ljava/lang/Object;[Ljava/lang/Object;)V", false));
                mn.instructions.insertBefore(insn, exit);
                count++;
            }
        }
        return count > 0;
    }

    private static void box(InsnList list, Type type) {
        Type boxed;
        switch (type.getSort()) {
            case Type.BOOLEAN:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Boolean", "valueOf",
                        "(Z)Ljava/lang/Boolean;", false));
                return;
            case Type.BYTE:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Byte", "valueOf",
                        "(B)Ljava/lang/Byte;", false));
                return;
            case Type.CHAR:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Character", "valueOf",
                        "(C)Ljava/lang/Character;", false));
                return;
            case Type.SHORT:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Short", "valueOf",
                        "(S)Ljava/lang/Short;", false));
                return;
            case Type.INT:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Integer", "valueOf",
                        "(I)Ljava/lang/Integer;", false));
                return;
            case Type.FLOAT:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Float", "valueOf",
                        "(F)Ljava/lang/Float;", false));
                return;
            case Type.LONG:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Long", "valueOf",
                        "(J)Ljava/lang/Long;", false));
                return;
            case Type.DOUBLE:
                list.add(new MethodInsnNode(Opcodes.INVOKESTATIC, "java/lang/Double", "valueOf",
                        "(D)Ljava/lang/Double;", false));
                return;
            default:
                return;
        }
    }
}
