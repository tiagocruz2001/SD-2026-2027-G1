package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.charset.StandardCharsets;
import java.io.ByteArrayOutputStream;
import java.io.ByteArrayInputStream;
import java.io.DataOutputStream;
import java.io.DataInputStream;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public final class Catalog {
    private final Path path;
    private final Map<String, EntradaCatalogo> entries = new ConcurrentHashMap<>();

    public Catalog(Path path) throws IOException {
        this.path = path;
        carregar();
    }

    public synchronized void adicionar(EntradaCatalogo entry) throws IOException {
        EntradaCatalogo previous = entries.putIfAbsent(entry.chunkId(), entry);
        if (previous != null) {
            throw new IllegalArgumentException("Chunk ja existe no catalogo: " + entry.chunkId());
        }
        try {
            gravarAtomico();
        } catch (IOException e) {
            entries.remove(entry.chunkId(), entry);
            throw e;
        }
    }

    public synchronized void confirmar(String chunkId, String replicaId) throws IOException {
        EntradaCatalogo entry = require(chunkId);
        boolean alreadyPresent = entry.replicas().contains(replicaId);
        EntradaCatalogo.Estado previousState = entry.estado();
        entry.confirmar(replicaId);
        if (entry.replicas().size() >= Wire.ackQuorum()) {
            entry.estado(EntradaCatalogo.Estado.DURAVEL);
        }
        try {
            gravarAtomico();
        } catch (IOException e) {
            if (!alreadyPresent) {
                entry.remover(replicaId);
            }
            entry.estado(previousState);
            throw e;
        }
    }

    public synchronized List<String> copias(String chunkId) {
        return new ArrayList<>(require(chunkId).replicas());
    }

    public synchronized EntradaCatalogo get(String chunkId) {
        return entries.get(chunkId);
    }

    public synchronized List<EntradaCatalogo> entradas() {
        return entries.values().stream().sorted(java.util.Comparator.comparing(EntradaCatalogo::chunkId)).toList();
    }

    public synchronized void adicionarReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo entry = require(chunkId);
        if (!entry.replicas().contains(replica)) {
            entry.confirmar(replica);
            try {
                gravarAtomico();
            } catch (IOException e) {
                entry.remover(replica);
                throw e;
            }
        }
    }

    public synchronized void removerReplica(String chunkId, String replica) throws IOException {
        EntradaCatalogo entry = require(chunkId);
        if (entry.replicas().contains(replica)) {
            entry.remover(replica);
            try {
                gravarAtomico();
            } catch (IOException e) {
                entry.confirmar(replica);
                throw e;
            }
        }
    }

    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        return entries.values().stream()
                .filter(entry -> entry.lsnDe() <= lsnAte && entry.lsnAte() >= lsnDe)
                .sorted(java.util.Comparator.comparing(EntradaCatalogo::lsnDe))
                .toList();
    }

    public synchronized int copiasNaoMortas(String chunkId, ReplicaRegistry registry) {
        EntradaCatalogo entry = require(chunkId);
        int count = 0;
        for (String replica : entry.replicas()) {
            ReplicaRegistry.Replica state = registry.get(replica);
            if (state != null && state.estado() != HeartbeatMonitor.Estado.MORTA) count++;
        }
        return count;
    }

    public synchronized byte[] paraManifesto() {
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(bytes)) {
            out.writeInt(entries.size());
            for (EntradaCatalogo entry : entradas()) {
                out.writeUTF(entry.chunkId());
                out.writeLong(entry.lsnDe());
                out.writeLong(entry.lsnAte());
                out.writeLong(entry.tamanho());
                out.writeUTF(entry.estado().name());
                Set<String> replicas = entry.replicas();
                out.writeInt(replicas.size());
                for (String replica : replicas) out.writeUTF(replica);
            }
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new IllegalStateException("Falha ao serializar manifesto", e);
        }
    }

    public synchronized void deManifesto(byte[] data) throws IOException {
        entries.clear();
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(data))) {
            int count = in.readInt();
            if (count < 0 || count > 1_000_000) throw new IOException("Manifesto com tamanho invalido");
            for (int i = 0; i < count; i++) {
                String chunkId = in.readUTF();
                long lsnDe = in.readLong();
                long lsnAte = in.readLong();
                long tamanho = in.readLong();
                EntradaCatalogo.Estado estado = EntradaCatalogo.Estado.valueOf(in.readUTF());
                int replicaCount = in.readInt();
                if (replicaCount < 0) throw new IOException("Manifesto com replicas invalidas");
                LinkedHashSet<String> replicas = new LinkedHashSet<>();
                for (int r = 0; r < replicaCount; r++) replicas.add(in.readUTF());
                entries.put(chunkId, new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, replicas, estado));
            }
        }
        gravarAtomico();
    }

    public synchronized void gravarAtomico() throws IOException {
        List<String> lines = entries.values().stream()
                .sorted(java.util.Comparator.comparing(EntradaCatalogo::chunkId))
                .map(entry -> entry.chunkId() + ";" + entry.lsnDe() + ";" + entry.lsnAte() + ";"
                        + entry.tamanho() + ";" + String.join(",", entry.replicas()) + ";"
                        + entry.estado())
                .toList();
        Path parent = path.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        Path temporary = path.resolveSibling(path.getFileName() + ".tmp");
        Files.write(temporary, lines, StandardCharsets.UTF_8);
        try {
            Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.deleteIfExists(temporary);
            throw e;
        }
    }

    private void carregar() throws IOException {
        if (!Files.exists(path)) return;
        for (String line : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 6) {
                throw new IOException("Linha invalida no catalogo: " + line);
            }
            LinkedHashSet<String> replicas = new LinkedHashSet<>();
            if (!fields[4].isBlank()) {
                replicas.addAll(List.of(fields[4].split(",")));
            }
            EntradaCatalogo entry = new EntradaCatalogo(fields[0], Long.parseLong(fields[1]),
                    Long.parseLong(fields[2]), Long.parseLong(fields[3]), replicas,
                    EntradaCatalogo.Estado.valueOf(fields[5]));
            entries.put(entry.chunkId(), entry);
        }
    }

    private EntradaCatalogo require(String chunkId) {
        EntradaCatalogo entry = entries.get(chunkId);
        if (entry == null) throw new IllegalArgumentException("Chunk ausente do catalogo: " + chunkId);
        return entry;
    }
}
