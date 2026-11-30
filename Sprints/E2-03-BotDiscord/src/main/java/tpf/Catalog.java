package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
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
