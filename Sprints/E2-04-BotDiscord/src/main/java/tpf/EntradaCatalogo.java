package tpf;

import java.util.LinkedHashSet;
import java.util.Set;

public final class EntradaCatalogo {
    public enum Estado { SELADO, DURAVEL }

    private final String chunkId;
    private final long lsnDe;
    private final long lsnAte;
    private final long tamanho;
    private final Set<String> replicas = new LinkedHashSet<>();
    private Estado estado;

    public EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho,
            Set<String> replicas, Estado estado) {
        if (chunkId == null || chunkId.isBlank() || lsnDe < 1 || lsnAte < lsnDe || tamanho < 0) {
            throw new IllegalArgumentException("Entrada de catalogo invalida");
        }
        this.chunkId = chunkId;
        this.lsnDe = lsnDe;
        this.lsnAte = lsnAte;
        this.tamanho = tamanho;
        if (replicas != null) this.replicas.addAll(replicas);
        this.estado = estado;
    }

    public String chunkId() { return chunkId; }
    public long lsnDe() { return lsnDe; }
    public long lsnAte() { return lsnAte; }
    public long tamanho() { return tamanho; }
    public synchronized Set<String> replicas() { return Set.copyOf(replicas); }
    public synchronized Estado estado() { return estado; }
    public synchronized void confirmar(String id) { replicas.add(id); }
    public synchronized void remover(String id) { replicas.remove(id); }
    public synchronized void estado(Estado value) { estado = value; }
}
