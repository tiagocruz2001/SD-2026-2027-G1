package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class Recovery {
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final byte[] masterKey;
    private final Consumer<String> event;
    private final Map<String, DataResponse> responses = new HashMap<>();
    private final Map<Integer, ManifestoResponse> manifestos = new HashMap<>();
    private volatile int latestManifestVersion;

    private record ManifestoResponse(int versao, byte[] dados, byte[] salt, byte[] nonce) {}

    private record DataResponse(String replica, String pedido, String chunkId, int versao,
                                byte[] salt, byte[] nonce, byte[] dados) {}

    public Recovery(Catalog catalog, ReplicaRegistry registry, PubSubHub hub,
                    byte[] masterKey, Consumer<String> event) {
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.masterKey = masterKey;
        this.event = event;
    }

    public synchronized void onData(String replica, String pedido, String chunkId,
                                    int versao, byte[] salt, byte[] nonce, byte[] dados) {
        responses.put(pedido, new DataResponse(replica, pedido, chunkId, versao, salt, nonce, dados));
        notifyAll();
    }

    public synchronized void onManifesto(int versao, byte[] dados, byte[] salt, byte[] nonce) {
        manifestos.put(versao, new ManifestoResponse(versao, dados, salt, nonce));
        notifyAll();
    }

    public synchronized DataResponse waitFor(String pedido, long timeoutMs) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            DataResponse response = responses.remove(pedido);
            if (response != null) return response;
            try {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) break;
                TimeUnit.NANOSECONDS.timedWait(this, remaining);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        responses.remove(pedido);
        return null;
    }

    private synchronized DataResponse takeData(String pedido) {
        return responses.remove(pedido);
    }

    public List<Registo> recuperar(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> chunks = catalog.chunksEntre(lsnDe, lsnAte);
        List<Registo> result = new ArrayList<>();
        Set<Long> missing = new LinkedHashSet<>();
        for (EntradaCatalogo entry : chunks) {
            byte[] padded = pedirChunk(entry.chunkId());
            if (padded == null) {
                for (long lsn = entry.lsnDe(); lsn <= entry.lsnAte(); lsn++) missing.add(lsn);
                continue;
            }
            for (Registo registo : Chunk.deserialize(padded)) {
                if (registo.getLsn() >= lsnDe && registo.getLsn() <= lsnAte) result.add(registo);
            }
        }
        result.sort(Comparator.comparingLong(Registo::getLsn));
        if (!missing.isEmpty()) event.accept("ERRO LSN em falta " + missing);
        return result;
    }

    public byte[] pedirChunk(String chunkId) {
        EntradaCatalogo entry = catalog.get(chunkId);
        if (entry == null) return null;
        List<String> replicas = new ArrayList<>(entry.replicas());
        replicas.sort(Comparator.comparingLong((String replica) -> {
            ReplicaRegistry.Replica state = registry.get(replica);
            return state == null ? Long.MAX_VALUE : state.heartbeat().ultimoHeartbeat();
        }).reversed());
        for (String replica : replicas) {
            ReplicaRegistry.Replica state = registry.get(replica);
            if (state == null || state.estado() == HeartbeatMonitor.Estado.MORTA) continue;
            String pedido = UUID.randomUUID().toString();
            hub.publish(Wire.replicaTopic(replica), "FETCH;" + pedido + ";" + chunkId);
            DataResponse response = waitFor(pedido, Wire.ACK_TIMEOUT_MS);
            if (response == null) continue;
            byte[] dados = response.dados();
            if (!ChunkCrypto.sha256Hex(dados).equals(chunkId)) {
                event.accept("INTEGRIDADE;" + chunkId + ";" + replica);
                continue;
            }
            try {
                byte[] plaintext = ChunkCrypto.decrypt(dados, masterKey,
                        response.salt(), response.nonce(), response.versao());
                return plaintext;
            } catch (IllegalArgumentException e) {
                event.accept("INTEGRIDADE;" + chunkId + ";" + replica);
            }
        }
        return null;
    }

    public int recuperarTudo(Path leaderDir, Reconciler reconciler) throws IOException {
        hub.publish(Wire.controlTopic(), "MANIFESTO?;recuperarTudo");
        hub.publish(Wire.controlTopic(), "INVENTARIO?;recuperarTudo");
        try {
            Thread.sleep(Wire.ESPERA_MANIFESTO_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        ManifestoResponse selected = null;
        synchronized (this) {
            for (ManifestoResponse candidate : manifestos.values()) {
                try {
                    byte[] plain = ChunkCrypto.decrypt(candidate.dados(), masterKey,
                            candidate.salt(), candidate.nonce(), ChunkCrypto.KEY_VERSION);
                    if (selected == null || candidate.versao() > selected.versao()) selected = candidate;
                } catch (Exception ignored) {
                    // Ignore adulterated, forjado or old/non-authenticating manifests.
                }
            }
        }
        if (selected != null) latestManifestVersion = selected.versao();
        if (selected == null) return 0;
        byte[] selectedPlain = ChunkCrypto.decrypt(selected.dados(), masterKey,
                selected.salt(), selected.nonce(), ChunkCrypto.KEY_VERSION);
        catalog.deManifesto(selectedPlain);
        List<Registo> registos = new ArrayList<>();
        for (EntradaCatalogo entry : catalog.entradas()) {
            byte[] padded = pedirChunk(entry.chunkId());
            if (padded != null) registos.addAll(Chunk.deserialize(padded));
        }
        registos.sort(Comparator.comparingLong(Registo::getLsn));
        if (!registos.isEmpty()) {
            escreverFicheirosRecuperados(registos,
                    leaderDir.resolve("registos.log"), leaderDir.resolve("catalogo.txt"));
            event.accept("RECUPERADO;" + registos.get(0).getLsn() + ";"
                    + registos.get(registos.size() - 1).getLsn() + ";" + registos.size());
        }
        return latestManifestVersion;
    }

    public int getManifestoVersion() { return 0; }

    public void escreverFicheirosRecuperados(List<Registo> registos, Path logPath,
                                             Path catalogPath) throws IOException {
        Path parent = logPath.toAbsolutePath().getParent();
        Files.createDirectories(parent);
        List<String> linhas = new ArrayList<>();
        for (Registo r : registos) {
            linhas.add(r.getLsn() + ";" + r.getInstante() + ";" + r.getAutor() + ";" + r.getCanal()
                    + ";" + Base64.getEncoder().encodeToString(r.getTexto().getBytes(StandardCharsets.UTF_8)));
        }
        Path logTmp = logPath.resolveSibling(logPath.getFileName() + ".tmp");
        Files.write(logTmp, linhas, StandardCharsets.UTF_8);
        Files.move(logTmp, logPath, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        catalog.gravarAtomico();
    }
}
