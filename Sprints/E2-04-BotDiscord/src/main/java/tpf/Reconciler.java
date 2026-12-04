package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

public final class Reconciler {
    private final Catalog catalog;
    private final ReplicaRegistry registry;
    private final PubSubHub hub;
    private final Path selados;
    private final Path desafios;
    private final Path eventos;
    private final byte[] masterKey;
    private final Consumer<String> event;
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private final Map<String, Map<String, Challenge>> pending = new HashMap<>();
    private final SecureRandom random = new SecureRandom();
    private final Map<String, byte[]> fetched = new HashMap<>();
    private int manifestoVersao;
    private long ultimaManifestacao;
    private boolean catalogoAlterado = true;
    private volatile boolean running;

    private record Challenge(int inicio, int comprimento, byte[] nonce, String esperado) {}

    public Reconciler(Catalog catalog, ReplicaRegistry registry, PubSubHub hub,
                      Path selados, Path desafios, Path eventos, byte[] masterKey,
                      Consumer<String> event) {
        this.catalog = catalog;
        this.registry = registry;
        this.hub = hub;
        this.selados = selados;
        this.desafios = desafios;
        this.eventos = eventos;
        this.masterKey = masterKey;
        this.event = event;
        carregarVersao();
        carregarDesafios();
    }

    public void start() {
        running = true;
        executor.scheduleAtFixedRate(this::ronda, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        running = false;
        executor.shutdownNow();
    }

    public int manifestoVersao() { return manifestoVersao; }
    public int reparacoesEmCurso() { synchronized (pending) { return pending.size(); } }

    private void ronda() {
        if (!running) return;
        try {
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifesto();
        } catch (Exception e) {
            event.accept("ERRO reconciliador " + e.getMessage());
        }
    }

    private void repararSubreplicados() throws IOException {
        List<EntradaCatalogo> sub = catalog.entradas().stream()
                .filter(entry -> catalog.copiasNaoMortas(entry.chunkId(), registry) < Wire.R)
                .sorted(Comparator.comparingInt((EntradaCatalogo entry) ->
                        catalog.copiasNaoMortas(entry.chunkId(), registry)))
                .limit(Wire.REPARACOES_POR_RONDA)
                .toList();
        for (EntradaCatalogo entry : sub) {
            int count = catalog.copiasNaoMortas(entry.chunkId(), registry);
            event.accept("SUBREPLICADO " + entry.chunkId() + " " + count + "/" + Wire.R);
            Set<String> exclude = entry.replicas();
            List<ReplicaRegistry.Replica> destinos = registry.reserveAndChoose(
                    entry.chunkId(), entry.tamanho(), Wire.R - count, exclude);
            byte[] bytes = obterBytes(entry);
            if (bytes == null) continue;
            String header = readHeader(entry.chunkId());
            String binB64 = Base64.getEncoder().encodeToString(bytes);
            String headerB64 = Base64.getEncoder().encodeToString(header.getBytes(StandardCharsets.UTF_8));
            for (ReplicaRegistry.Replica destino : destinos) {
                event.accept("REPARACAO;" + entry.chunkId() + ";" + origem(entry) + ";" + destino.id());
                hub.publish(Wire.replicaTopic(destino.id()),
                        "STORE;" + entry.chunkId() + ";" + headerB64 + ";" + binB64);
                executor.schedule(() -> registry.libertar(destino.id(), entry.tamanho()),
                        Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
        }
    }

    private byte[] obterBytes(EntradaCatalogo entry) throws IOException {
        Path bin = selados.resolve(entry.chunkId() + ".bin");
        if (Files.exists(bin)) {
            byte[] bytes = Files.readAllBytes(bin);
            if (ChunkCrypto.sha256Hex(bytes).equals(entry.chunkId())) return bytes;
        }
        byte[] cached = fetched.get(entry.chunkId());
        if (cached != null) return cached;
        for (String replica : entry.replicas()) {
            ReplicaRegistry.Replica state = registry.get(replica);
            if (state == null || state.estado() == HeartbeatMonitor.Estado.MORTA) continue;
            String pedido = UUID.randomUUID().toString();
            hub.publish(Wire.replicaTopic(replica), "FETCH;" + pedido + ";" + entry.chunkId());
            return null;
        }
        return null;
    }

    private String origem(EntradaCatalogo entry) {
        for (String replica : entry.replicas()) {
            ReplicaRegistry.Replica state = registry.get(replica);
            if (state != null && state.estado() != HeartbeatMonitor.Estado.MORTA) return replica;
        }
        return "local";
    }

    private String readHeader(String chunkId) throws IOException {
        Path hdr = selados.resolve(chunkId + ".hdr");
        return Files.exists(hdr) ? Files.readString(hdr, StandardCharsets.UTF_8).trim() : "";
    }

    private void removerExcesso() throws IOException {
        for (EntradaCatalogo entry : catalog.entradas()) {
            Set<String> copies = entry.replicas();
            if (copies.size() <= Wire.R) continue;
            event.accept("EXCESSO " + entry.chunkId() + " " + copies.size() + "/" + Wire.R);
            List<String> removals = copies.stream()
                    .sorted(Comparator.comparingLong(replica -> {
                        ReplicaRegistry.Replica state = registry.get(replica);
                        return state == null ? Long.MAX_VALUE : state.livre();
                    }))
                    .limit(copies.size() - Wire.R)
                    .toList();
            for (String replica : removals) {
                hub.publish(Wire.replicaTopic(replica), "DELETE;" + entry.chunkId());
                catalog.removerReplica(entry.chunkId(), replica);
                event.accept("REMOVIDO " + entry.chunkId() + " " + replica);
                catalogoAlterado = true;
            }
        }
    }

    private void desafiarPosse() {
        List<EntradaCatalogo> entries = catalog.entradas();
        if (entries.isEmpty()) return;
        for (int attempt = 0; attempt < 20; attempt++) {
            EntradaCatalogo entry = entries.get(random.nextInt(entries.size()));
            List<String> replicas = new ArrayList<>(entry.replicas());
            if (replicas.isEmpty()) continue;
            String replica = replicas.get(random.nextInt(replicas.size()));
            ReplicaRegistry.Replica state = registry.get(replica);
            if (state == null || state.estado() == HeartbeatMonitor.Estado.MORTA) continue;
            Challenge challenge = challengeFor(entry.chunkId(), entry.tamanho());
            if (challenge == null) continue;
            String pedido = UUID.randomUUID().toString();
            synchronized (pending) {
                pending.computeIfAbsent(pedido, key -> new HashMap<>()).put(replica, challenge);
            }
            hub.publish(Wire.replicaTopic(replica),
                    "POSSE?;" + pedido + ";" + entry.chunkId() + ";" + challenge.inicio + ";"
                            + challenge.comprimento + ";" +
                            Base64.getEncoder().encodeToString(challenge.nonce));
            executor.schedule(() -> timeoutPosse(pedido, replica, entry.chunkId()), 
                    Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
            return;
        }
    }

    private Challenge challengeFor(String chunkId, long tamanho) {
        Path bin = selados.resolve(chunkId + ".bin");
        long size;
        try {
            size = Files.exists(bin) ? Files.size(bin) : tamanho;
        } catch (IOException e) {
            size = tamanho;
        }
        if (size <= 0) return null;
        int comprimento = (int) Math.min(Wire.DESAFIO_BYTES, size);
        int inicio = random.nextInt((int) size - comprimento + 1);
        byte[] nonce = new byte[32];
        random.nextBytes(nonce);
        String esperado;
        if (Files.exists(bin)) {
            try {
                byte[] data = Files.readAllBytes(bin);
                if (inicio + comprimento > data.length) return null;
                byte[] range = Arrays.copyOfRange(data, inicio, inicio + comprimento);
                byte[] combined = new byte[nonce.length + range.length];
                System.arraycopy(nonce, 0, combined, 0, nonce.length);
                System.arraycopy(range, 0, combined, nonce.length, range.length);
                esperado = ChunkCrypto.sha256Hex(combined);
            } catch (IOException e) {
                return null;
            }
        } else {
            return null;
        }
        return new Challenge(inicio, comprimento, nonce, esperado);
    }

    public void onPosse(String replica, String pedido, String hash) {
        Challenge challenge;
        synchronized (pending) {
            Map<String, Challenge> byReplica = pending.get(pedido);
            challenge = byReplica == null ? null : byReplica.remove(replica);
            if (byReplica != null && byReplica.isEmpty()) pending.remove(pedido);
        }
        if (challenge == null) return;
        if (!challenge.esperado.equals(hash)) falhouPosse(replica, pedido);
    }

    private void timeoutPosse(String pedido, String replica, String chunkId) {
        Challenge challenge;
        synchronized (pending) {
            Map<String, Challenge> byReplica = pending.get(pedido);
            challenge = byReplica == null ? null : byReplica.remove(replica);
            if (byReplica != null && byReplica.isEmpty()) pending.remove(pedido);
        }
        if (challenge != null) falhouPosse(replica, chunkId);
    }

    private void falhouPosse(String replica, String chunkId) {
        event.accept("POSSE_FALHOU " + replica + " " + chunkId);
        try {
            catalog.removerReplica(chunkId, replica);
            catalogoAlterado = true;
        } catch (IOException e) {
            event.accept("ERRO POSSE " + e.getMessage());
        }
    }

    private void publicarManifesto() throws IOException {
        long agora = System.currentTimeMillis();
        if (!catalogoAlterado && agora - ultimaManifestacao < Wire.MANIFESTO_MS) return;
        byte[] plain = catalog.paraManifesto();
        byte[] salt = new byte[32];
        byte[] nonce = new byte[12];
        random.nextBytes(salt);
        random.nextBytes(nonce);
        byte[] cipher = ChunkCrypto.encrypt(plain, masterKey, salt, nonce, ChunkCrypto.KEY_VERSION);
        String chunkId = ChunkCrypto.sha256Hex(cipher);
        manifestoVersao++;
        ultimaManifestacao = agora;
        catalogoAlterado = false;
        for (ReplicaRegistry.Replica replica : registry.snapshot()) {
            if (replica.estado() != HeartbeatMonitor.Estado.MORTA) {
                hub.publish(Wire.replicaTopic(replica.id()),
                        "MANIFESTO;" + manifestoVersao + ";" + chunkId + ";"
                                + ChunkCrypto.KEY_VERSION + ";"
                                + Base64.getEncoder().encodeToString(salt) + ";"
                                + Base64.getEncoder().encodeToString(nonce) + ";"
                                + Base64.getEncoder().encodeToString(cipher));
            }
        }
        event.accept("MANIFESTO;" + manifestoVersao);
        persistirDesafios();
    }

    public void onInventario(String replica, String[] ids) throws IOException {
        ReplicaRegistry.Replica state = registry.get(replica);
        if (state != null && state.estado() == HeartbeatMonitor.Estado.MORTA) {
            event.accept("REGRESSO " + replica);
        }
        Set<String> inventory = new LinkedHashSet<>(Arrays.asList(ids));
        for (EntradaCatalogo entry : catalog.entradas()) {
            if (inventory.contains(entry.chunkId())) {
                catalog.adicionarReplica(entry.chunkId(), replica);
                catalogoAlterado = true;
            }
        }
        for (String chunkId : ids) {
            if (catalog.get(chunkId) == null) {
                hub.publish(Wire.replicaTopic(replica), "DELETE;" + chunkId);
                event.accept("REMOVIDO " + chunkId + " " + replica);
            }
        }
    }

    public void onData(String replica, String pedido, String chunkId, int version,
                       byte[] salt, byte[] nonce, byte[] data) throws IOException {
        if (!ChunkCrypto.sha256Hex(data).equals(chunkId)) {
            event.accept("INTEGRIDADE;" + chunkId + ";" + replica);
            return;
        }
        fetched.put(chunkId, data);
    }

    private void carregarVersao() {
        manifestoVersao = 0;
    }

    private void carregarDesafios() {
        if (!Files.exists(desafios)) return;
    }

    private void persistirDesafios() {
        try {
            Files.writeString(desafios, "", StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        } catch (IOException e) {
            event.accept("ERRO desafios " + e.getMessage());
        }
    }

    public void precalcularDesafios(Sealed sealed) {
        Challenge challenge = challengeFor(sealed.getChunkId(), sealed.getCipherText().length);
        if (challenge == null) return;
        try {
            Files.writeString(desafios,
                    sealed.getChunkId() + ";" + challenge.inicio + ";" + challenge.comprimento + ";"
                            + Base64.getEncoder().encodeToString(challenge.nonce) + ";" + challenge.esperado
                            + System.lineSeparator(),
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            event.accept("ERRO desafios " + e.getMessage());
        }
    }

    public void marcarCatalogoAlterado() { catalogoAlterado = true; }
}
