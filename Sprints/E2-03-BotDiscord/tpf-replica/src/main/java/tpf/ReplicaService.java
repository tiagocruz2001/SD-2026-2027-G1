package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public final class ReplicaService implements WebSocket.Listener {
    private final String id;
    private final URI hubUri;
    private final long quota;
    private final String token;
    private final Path dataDir;
    private final Path eventFile;
    private final KeyPair keyPair;
    private final String publicKeyB64;
    private final Object storageLock = new Object();
    private final StringBuilder incoming = new StringBuilder();
    private volatile long used;
    private volatile WebSocket socket;
    private volatile CountDownLatch disconnected;
    private volatile ScheduledExecutorService heartbeats;

    ReplicaService(String id, URI hubUri, long quota, String token) throws Exception {
        this(id, hubUri, quota, token, Path.of("dados-" + id), Path.of("eventos-" + id + ".txt"));
    }

    ReplicaService(String id, URI hubUri, long quota, String token,
            Path dataDir, Path eventFile) throws Exception {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}") || quota < 0) {
            throw new IllegalArgumentException("Id ou quota invalido");
        }
        this.id = id;
        this.hubUri = hubUri;
        this.quota = quota;
        this.token = token;
        this.dataDir = dataDir;
        this.eventFile = eventFile;
        Files.createDirectories(dataDir);
        this.keyPair = loadOrCreateKeyPair();
        this.publicKeyB64 = Base64.getEncoder().encodeToString(keyPair.getPublic().getEncoded());
        this.used = calculateUsed();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.out.println("Uso: ReplicaService <id> <url> <quotaBytes> [token]");
            return;
        }
        ReplicaService service = new ReplicaService(args[0], URI.create(args[1]),
                Long.parseLong(args[2]), args.length == 4 ? args[3] : null);
        service.run();
    }

    private void run() throws InterruptedException {
        long backoff = 1000;
        while (!Thread.currentThread().isInterrupted()) {
            disconnected = new CountDownLatch(1);
            try {
                socket = HttpClient.newHttpClient().newWebSocketBuilder()
                        .buildAsync(hubUri, this).join();
                disconnected.await();
                backoff = Wire.BACKOFF_MIN_MS;
            } catch (RuntimeException e) {
                event("ERRO " + e.getMessage());
            }
            stopHeartbeat();
            if (Thread.currentThread().isInterrupted()) break;
            event("RELIGAR " + backoff);
            Thread.sleep(backoff);
            backoff = Math.min(Wire.BACKOFF_MAX_MS, Math.max(Wire.BACKOFF_MIN_MS, backoff * 2));
        }
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        this.socket = webSocket;
        event("LIGADO");
        String hello = token == null || token.isBlank()
                ? "OLA;" + id
                : "OLA;" + id + ";" + publicKeyB64 + ";" + token;
        webSocket.sendText(hello, true);
        WebSocket.Listener.super.onOpen(webSocket);
    }

    @Override
    public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
        String complete = null;
        synchronized (incoming) {
            incoming.append(data);
            if (last) {
                complete = incoming.toString();
                incoming.setLength(0);
            }
        }
        if (complete != null) {
            try {
                processMessage(webSocket, complete);
            } catch (Exception e) {
                event("ERRO " + e.getMessage());
                webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Mensagem invalida");
            }
        }
        return WebSocket.Listener.super.onText(webSocket, data, last);
    }

    private void processMessage(WebSocket webSocket, String message) throws Exception {
        String[] fields = message.split(";", 4);
        if ("DESAFIO".equals(fields[0]) && fields.length == 2) {
            byte[] nonce = Base64.getDecoder().decode(fields[1]);
            String nonceB64 = Base64.getEncoder().encodeToString(nonce);
            Signature signer = Signature.getInstance("Ed25519");
            signer.initSign(keyPair.getPrivate());
            signer.update(("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8));
            String proof = Base64.getEncoder().encodeToString(signer.sign());
            webSocket.sendText("PROVA;" + id + ";" + proof, true);
            return;
        }
        if ("AUTENTICADO".equals(fields[0]) && fields.length == 2 && id.equals(fields[1])) {
            webSocket.sendText("SUB;" + Wire.replicaTopic(id), true);
            webSocket.sendText("SUB;" + Wire.controlTopic(), true);
            startHeartbeat(webSocket);
            publish(webSocket, "INVENTARIO;" + id + ";" + String.join(",", inventory()));
            return;
        }
        if (message.startsWith("STORE;")) {
            store(webSocket, message);
            return;
        }
        event("ERRO Mensagem desconhecida do hub");
        webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "Mensagem desconhecida");
    }

    private void startHeartbeat(WebSocket webSocket) {
        stopHeartbeat();
        heartbeats = Executors.newSingleThreadScheduledExecutor();
        heartbeats.scheduleAtFixedRate(() -> sendHeartbeat(webSocket), 0,
                Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private void sendHeartbeat(WebSocket webSocket) {
        synchronized (storageLock) {
            publish(webSocket, "HB;" + id + ";" + used + ";" + quota);
        }
    }

    private void publish(WebSocket webSocket, String message) {
        if (webSocket.isOutputClosed()) return;
        webSocket.sendText("PUB;" + Wire.leaderTopic() + ";" + message, true);
    }

    void store(WebSocket webSocket, String message) throws IOException {
        String[] fields = message.split(";", -1);
        if (fields.length != 4) {
            throw new IllegalArgumentException("STORE mal formado");
        }
        String chunkId = fields[1];
        byte[] header = Base64.getDecoder().decode(fields[2]);
        byte[] bin = Base64.getDecoder().decode(fields[3]);
        if (!chunkId.matches("[0-9a-f]{64}") || !sha256Hex(bin).equals(chunkId)) {
            event("ERRO SHA256 divergente " + chunkId);
            return;
        }
        synchronized (storageLock) {
            Path binPath = dataDir.resolve(chunkId + ".bin");
            Path hdrPath = dataDir.resolve(chunkId + ".hdr");
            if (Files.exists(binPath) && Files.exists(hdrPath)) {
                byte[] stored = Files.readAllBytes(binPath);
                if (sha256Hex(stored).equals(chunkId)
                        && Arrays.equals(Files.readAllBytes(hdrPath), header)) {
                    publishAck(webSocket, chunkId, stored);
                    return;
                }
            }
            if (Files.exists(binPath)) {
                used = Math.max(0, used - Files.size(binPath));
                Files.delete(binPath);
            }
            Files.deleteIfExists(hdrPath);
            if (used + bin.length > quota) {
                event("QUOTA " + chunkId);
                return;
            }
            Path binTmp = dataDir.resolve(chunkId + ".bin.tmp");
            Path hdrTmp = dataDir.resolve(chunkId + ".hdr.tmp");
            Files.write(binTmp, bin, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            Files.write(hdrTmp, header, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            try {
                Files.move(binTmp, binPath, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
                Files.move(hdrTmp, hdrPath, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException e) {
                Files.deleteIfExists(binTmp);
                Files.deleteIfExists(hdrTmp);
                Files.deleteIfExists(binPath);
                throw e;
            }
            used = Math.addExact(used, bin.length);
            event("STORE " + chunkId + " " + bin.length);
            publishAck(webSocket, chunkId, bin);
        }
    }

    private void publishAck(WebSocket webSocket, String chunkId, byte[] bin) {
        publish(webSocket, "ACK;" + id + ";" + chunkId + ";" + sha256Hex(bin));
    }

    private List<String> inventory() throws IOException {
        List<String> ids = new ArrayList<>();
        try (var files = Files.list(dataDir)) {
            files.filter(path -> path.getFileName().toString().endsWith(".bin"))
                    .forEach(path -> ids.add(path.getFileName().toString().replaceFirst("\\.bin$", "")));
        }
        ids.sort(String::compareTo);
        return ids;
    }

    private long calculateUsed() throws IOException {
        try (var files = Files.list(dataDir)) {
            return files.filter(path -> path.getFileName().toString().endsWith(".bin"))
                    .mapToLong(path -> {
                        try {
                            return Files.size(path);
                        } catch (IOException e) {
                            throw new java.io.UncheckedIOException(e);
                        }
                    }).sum();
        }
    }

    private KeyPair loadOrCreateKeyPair() throws Exception {
        Path privatePath = dataDir.resolve("private.pk8");
        Path publicPath = dataDir.resolve("public.x509");
        KeyFactory factory = KeyFactory.getInstance("Ed25519");
        if (Files.exists(privatePath) && Files.exists(publicPath)) {
            return new KeyPair(factory.generatePublic(new X509EncodedKeySpec(Files.readAllBytes(publicPath))),
                    factory.generatePrivate(new PKCS8EncodedKeySpec(Files.readAllBytes(privatePath))));
        }
        KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        KeyPair generated = generator.generateKeyPair();
        writeAtomic(privatePath, generated.getPrivate().getEncoded());
        writeAtomic(publicPath, generated.getPublic().getEncoded());
        try {
            Set<PosixFilePermission> ownerOnly = PosixFilePermissions.fromString("rw-------");
            Files.setPosixFilePermissions(privatePath, ownerOnly);
            Files.setPosixFilePermissions(publicPath, ownerOnly);
        } catch (UnsupportedOperationException | SecurityException ignored) {
            event("AVISO Permissoes POSIX indisponiveis");
        }
        return generated;
    }

    private static void writeAtomic(Path path, byte[] bytes) throws IOException {
        Path temporary = path.resolveSibling(path.getFileName() + ".tmp");
        Files.write(temporary, bytes, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
        try {
            Files.move(temporary, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.deleteIfExists(temporary);
            throw e;
        }
    }

    long usedBytes() { return used; }

    private static String sha256Hex(byte[] data) {
        return tpf.Crypto.sha256Hex(data);
    }

    private void stopHeartbeat() {
        ScheduledExecutorService current = heartbeats;
        if (current != null) {
            current.shutdownNow();
            heartbeats = null;
        }
    }

    private void event(String message) {
        String line = Instant.now() + ";" + message;
        System.out.println(line);
        try {
            Files.writeString(eventFile, line + System.lineSeparator(), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        event("DESLIGADO " + reason);
        stopHeartbeat();
        CountDownLatch latch = disconnected;
        if (latch != null) latch.countDown();
        return WebSocket.Listener.super.onClose(webSocket, statusCode, reason);
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        event("ERRO " + error.getMessage());
        CountDownLatch latch = disconnected;
        if (latch != null) latch.countDown();
    }
}
