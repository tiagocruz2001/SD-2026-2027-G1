package tpf;

public final class Wire {
    public static final long PERIODO_HB_MS = Long.getLong("tpf.periodoHbMs", 2000L);
    public static final long BACKOFF_MIN_MS = Long.getLong("tpf.backoffMinMs", 1000L);
    public static final long BACKOFF_MAX_MS = Long.getLong("tpf.backoffMaxMs", 30000L);

    private Wire() { }

    public static String replicaTopic(String id) { return "tpf-r-" + id; }
    public static String leaderTopic() { return "tpf-lider"; }
    public static String controlTopic() { return "tpf-ctl"; }
}
