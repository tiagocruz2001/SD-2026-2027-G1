package tpf;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

public final class ReplicaRegistry {
    public static final class Replica {
        private final String id;
        private final HeartbeatMonitor heartbeat = new HeartbeatMonitor();
        private long quota;
        private long usados;
        private long reservados;
        private long reservadosReportados;

        private Replica(String id) {
            this.id = id;
        }

        public String id() { return id; }
        public HeartbeatMonitor.Estado estado() { return heartbeat.estado(); }
        public long quota() { return quota; }
        public long usados() { return usados; }
        public long reservados() { return reservados; }
        public long livre() { return Math.max(0, quota - usados - reservados); }
        public HeartbeatMonitor heartbeat() { return heartbeat; }
    }

    private final Map<String, Replica> replicas = new HashMap<>();
    private final Consumer<String> event;

    public ReplicaRegistry(Consumer<String> event) {
        this.event = event;
    }

    public synchronized void onHeartbeat(String id, long usados, long quota, long agora) {
        if (id == null || id.isBlank() || usados < 0 || quota < usados) {
            throw new IllegalArgumentException("Heartbeat de replica invalido");
        }
        Replica replica = replicas.computeIfAbsent(id, Replica::new);
        HeartbeatMonitor.Estado anterior = replica.heartbeat.estado();
        if (usados > replica.usados) {
            long aumento = usados - replica.usados;
            long porReportar = replica.reservados - replica.reservadosReportados;
            replica.reservadosReportados += Math.min(aumento, porReportar);
        } else if (usados < replica.usados) {
            long diminuicao = replica.usados - usados;
            replica.reservadosReportados = Math.max(0, replica.reservadosReportados - diminuicao);
        }
        replica.usados = usados;
        replica.quota = quota;
        replica.heartbeat.onHeartbeat(agora);
        if (anterior != HeartbeatMonitor.Estado.VIVA) {
            event.accept("ESTADO " + id + " " + anterior + " -> VIVA");
        }
    }

    public synchronized List<String> atualizarEstados(long agora) {
        List<String> changes = new ArrayList<>();
        for (Replica replica : replicas.values()) {
            HeartbeatMonitor.Estado old = replica.heartbeat.estado();
            HeartbeatMonitor.Estado current = replica.heartbeat.atualizar(agora);
            if (old != current) {
                String message = "ESTADO " + replica.id + " " + old + " -> " + current;
                changes.add(message);
                event.accept(message);
            }
        }
        return changes;
    }

    public synchronized List<Replica> reserveAndChoose(String chunkId, long tamanho, int count,
            Set<String> exclude) {
        if (tamanho < 0 || count < 0) {
            throw new IllegalArgumentException("Tamanho/count invalidos");
        }
        List<Placement.Candidate> candidates = new ArrayList<>();
        for (Replica replica : replicas.values()) {
            if (replica.estado() != HeartbeatMonitor.Estado.MORTA) {
                candidates.add(new Placement.Candidate(replica.id, replica.livre()));
            }
        }
        List<String> selected = Placement.choose(chunkId, tamanho, count, candidates, exclude);
        List<Replica> reserved = new ArrayList<>();
        for (String id : selected) {
            Replica replica = replicas.get(id);
            replica.reservados = Math.addExact(replica.reservados, tamanho);
            reserved.add(replica);
        }
        return reserved;
    }

    public synchronized boolean confirmarReserva(String id, long tamanho) {
        Replica replica = replicas.get(id);
        if (replica == null || tamanho < 0 || replica.reservados < tamanho) {
            return false;
        }
        long jaReportado = Math.min(tamanho, replica.reservadosReportados);
        replica.reservados -= tamanho;
        replica.reservadosReportados -= jaReportado;
        replica.usados = Math.addExact(replica.usados, tamanho - jaReportado);
        return true;
    }

    public synchronized boolean temReserva(String id, long tamanho) {
        Replica replica = replicas.get(id);
        return replica != null && tamanho >= 0 && replica.reservados >= tamanho;
    }

    public synchronized void libertar(String id, long tamanho) {
        Replica replica = replicas.get(id);
        if (replica != null && tamanho >= 0 && replica.reservados >= tamanho) {
            long jaReportado = Math.min(tamanho, replica.reservadosReportados);
            replica.reservados -= tamanho;
            replica.reservadosReportados -= jaReportado;
        }
    }

    public synchronized Replica get(String id) {
        return replicas.get(id);
    }

    public synchronized List<Replica> snapshot() {
        return replicas.values().stream().sorted(Comparator.comparing(Replica::id)).toList();
    }

    public synchronized void remover(String id) {
        Replica removed = replicas.remove(id);
        if (removed != null) {
            event.accept("ESTADO " + id + " removida da colocacao");
        }
    }

    public synchronized Collection<String> ids() {
        return List.copyOf(new HashSet<>(replicas.keySet()));
    }
}
