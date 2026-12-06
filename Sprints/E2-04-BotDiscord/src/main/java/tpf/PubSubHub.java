package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

public final class PubSubHub extends WebSocketServer {
    private enum State { NOVA, DESAFIADA, AUTENTICADA }

    private static final class Session {
        private volatile State state = State.NOVA;
        private String id;
        private String token;
        private String publicKeyB64;
        private byte[] nonce;
        private boolean newRegistration;
        private final Set<String> subscriptions = ConcurrentHashMap.newKeySet();
    }

    private final Map<WebSocket, Session> sessions = new ConcurrentHashMap<>();
    private final Map<String, String> registeredKeys = new ConcurrentHashMap<>();
    private final Map<String, Long> tokens = new ConcurrentHashMap<>();
    private final Path replicasFile;
    private final BiConsumer<String, String> leaderMessage;
    private final java.util.function.Consumer<String> event;
    private final SecureRandom random = new SecureRandom();

    public PubSubHub(int port, Path replicasFile, BiConsumer<String, String> leaderMessage,
            java.util.function.Consumer<String> event) throws IOException {
        super(new java.net.InetSocketAddress(port));
        this.replicasFile = replicasFile;
        this.leaderMessage = leaderMessage;
        this.event = event;
        loadReplicas();
    }

    public synchronized String gerarToken() {
        long now = System.currentTimeMillis();
        tokens.entrySet().removeIf(entry -> now - entry.getValue() >= Wire.TOKEN_VALIDADE_MS);
        byte[] raw = new byte[32];
        random.nextBytes(raw);
        String token = Base64.getUrlEncoder().withoutPadding().encodeToString(raw);
        tokens.put(token, now);
        return token;
    }

    public void publish(String topic, String message) {
        for (Map.Entry<WebSocket, Session> entry : sessions.entrySet()) {
            Session session = entry.getValue();
            if (session.state == State.AUTENTICADA && session.subscriptions.contains(topic)
                    && entry.getKey().isOpen()) {
                entry.getKey().send(message);
            }
        }
    }

    public synchronized Set<String> registeredIds() {
        return Set.copyOf(registeredKeys.keySet());
    }

    public synchronized void removerReplica(String id) throws IOException {
        String previousKey = registeredKeys.remove(id);
        try {
            persistReplicas();
        } catch (IOException e) {
            if (previousKey != null) {
                registeredKeys.put(id, previousKey);
            }
            throw e;
        }
        for (Map.Entry<WebSocket, Session> entry : sessions.entrySet()) {
            if (id.equals(entry.getValue().id)) {
                entry.getKey().close(1008, "Replica revogada");
            }
        }
    }

    @Override
    public void onOpen(WebSocket connection, ClientHandshake handshake) {
        sessions.put(connection, new Session());
    }

    @Override
    public void onMessage(WebSocket connection, String message) {
        Session session = sessions.get(connection);
        if (session == null) {
            protocolError(connection, "Sessao ausente");
            return;
        }
        try {
            if (session.state == State.NOVA) {
                onHello(connection, session, message);
            } else if (session.state == State.DESAFIADA) {
                onProof(connection, session, message);
            } else {
                onAuthenticatedMessage(connection, session, message);
            }
        } catch (Exception e) {
            protocolError(connection, e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
        }
    }

    private synchronized void onHello(WebSocket connection, Session session, String message) {
        if (!message.startsWith("OLA;")) {
            throw new IllegalArgumentException("Esperado OLA");
        }
        String[] fields = message.split(";", -1);
        if (fields.length == 2) {
            session.id = requireId(fields[1]);
            session.publicKeyB64 = registeredKeys.get(session.id);
            if (session.publicKeyB64 == null) {
                throw new IllegalArgumentException("Replica nao registada");
            }
        } else if (fields.length == 4) {
            session.id = requireId(fields[1]);
            session.publicKeyB64 = fields[2];
            session.token = fields[3];
            String existingKey = registeredKeys.get(session.id);
            if (existingKey != null && !existingKey.equals(session.publicKeyB64)) {
                throw new IllegalArgumentException("Chave diferente para id registado");
            }
            if (existingKey == null && !tokenValid(session.token)) {
                throw new IllegalArgumentException("Token invalido, expirado ou usado");
            }
            session.newRegistration = existingKey == null;
            decodePublicKey(session.publicKeyB64);
        } else {
            throw new IllegalArgumentException("OLA mal formado");
        }
        session.nonce = new byte[32];
        random.nextBytes(session.nonce);
        session.state = State.DESAFIADA;
        connection.send("DESAFIO;" + Base64.getEncoder().encodeToString(session.nonce));
    }

    private synchronized void onProof(WebSocket connection, Session session, String message) throws IOException {
        String[] fields = message.split(";", -1);
        if (fields.length != 3 || !"PROVA".equals(fields[0]) || !session.id.equals(fields[1])) {
            throw new IllegalArgumentException("PROVA fora de ordem ou mal formada");
        }
        if (!verificarProva(session.publicKeyB64, session.id, session.nonce, fields[2])) {
            throw new IllegalArgumentException("PROVA Ed25519 invalida");
        }
        if (session.newRegistration) {
            Long issued = tokens.get(session.token);
            if (issued == null || System.currentTimeMillis() - issued >= Wire.TOKEN_VALIDADE_MS) {
                throw new IllegalArgumentException("Token expirado durante autenticacao");
            }
            String previous = registeredKeys.get(session.id);
            if (previous != null) {
                if (!previous.equals(session.publicKeyB64)) {
                    throw new IllegalArgumentException("Id registado com outra chave");
                }
                throw new IllegalArgumentException("Token de primeiro registo ja consumido");
            }
            registeredKeys.put(session.id, session.publicKeyB64);
            try {
                persistReplicas();
            } catch (IOException e) {
                registeredKeys.remove(session.id, session.publicKeyB64);
                throw e;
            }
            if (!tokens.remove(session.token, issued)) {
                registeredKeys.remove(session.id, session.publicKeyB64);
                throw new IllegalArgumentException("Id registado com outra chave");
            }
        }
        session.nonce = null;
        session.token = null;
        session.state = State.AUTENTICADA;
        connection.send("AUTENTICADO;" + session.id);
        event.accept("AUTENTICADA " + session.id);
    }

    private void onAuthenticatedMessage(WebSocket connection, Session session, String message) {
        String[] fields = message.split(";", 3);
        if (fields.length < 2) {
            throw new IllegalArgumentException("Mensagem autenticada mal formada");
        }
        switch (fields[0]) {
            case "SUB" -> {
                if (fields.length != 2 || !allowedSubscription(session.id, fields[1])) {
                    throw new IllegalArgumentException("SUB nao autorizado");
                }
                session.subscriptions.add(fields[1]);
            }
            case "PUB" -> {
                if (fields.length != 3 || !Wire.leaderTopic().equals(fields[1])) {
                    throw new IllegalArgumentException("PUB nao autorizado");
                }
                leaderMessage.accept(session.id, fields[2]);
            }
            case "OLA", "PROVA" -> throw new IllegalArgumentException("Mensagem fora de ordem");
            default -> throw new IllegalArgumentException("Tipo de mensagem desconhecido");
        }
    }

    public boolean verificarProva(String publicKeyB64, String id, byte[] nonce, String signatureB64) {
        try {
            PublicKey publicKey = decodePublicKey(publicKeyB64);
            String nonceB64 = Base64.getEncoder().encodeToString(nonce);
            byte[] challenge = ("tpf-registo|" + id + "|" + nonceB64).getBytes(StandardCharsets.UTF_8);
            Signature verifier = Signature.getInstance("Ed25519");
            verifier.initVerify(publicKey);
            verifier.update(challenge);
            return verifier.verify(Base64.getDecoder().decode(signatureB64));
        } catch (Exception e) {
            return false;
        }
    }

    private boolean tokenValid(String token) {
        Long issued = tokens.get(token);
        return issued != null && System.currentTimeMillis() - issued < Wire.TOKEN_VALIDADE_MS;
    }

    private static boolean allowedSubscription(String id, String topic) {
        return Wire.replicaTopic(id).equals(topic) || Wire.controlTopic().equals(topic);
    }

    private static String requireId(String id) {
        if (id == null || !id.matches("[A-Za-z0-9_-]{1,64}")) {
            throw new IllegalArgumentException("Id de replica invalido");
        }
        return id;
    }

    private static PublicKey decodePublicKey(String encoded) {
        try {
            byte[] key = Base64.getDecoder().decode(encoded);
            return KeyFactory.getInstance("Ed25519").generatePublic(new X509EncodedKeySpec(key));
        } catch (Exception e) {
            throw new IllegalArgumentException("Chave publica Ed25519 invalida", e);
        }
    }

    private void loadReplicas() throws IOException {
        if (!Files.exists(replicasFile)) return;
        for (String line : Files.readAllLines(replicasFile, StandardCharsets.UTF_8)) {
            if (line.isBlank()) continue;
            String[] fields = line.split(";", -1);
            if (fields.length != 2) throw new IOException("Linha invalida em replicas.txt");
            decodePublicKey(fields[1]);
            registeredKeys.put(requireId(fields[0]), fields[1]);
        }
    }

    private void persistReplicas() throws IOException {
        Path temporary = replicasFile.resolveSibling(replicasFile.getFileName() + ".tmp");
        var lines = registeredKeys.entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(entry -> entry.getKey() + ";" + entry.getValue()).toList();
        Files.write(temporary, lines, StandardCharsets.UTF_8);
        try {
            Files.move(temporary, replicasFile,
                    StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException e) {
            Files.deleteIfExists(temporary);
            throw e;
        }
    }

    private void protocolError(WebSocket connection, String reason) {
        Session session = sessions.get(connection);
        String id = session == null || session.id == null ? "desconhecida" : session.id;
        event.accept("ERRO " + id + " " + reason);
        connection.close(1008, reason);
    }

    @Override
    public void onClose(WebSocket connection, int code, String reason, boolean remote) {
        Session session = sessions.remove(connection);
        if (session != null && session.id != null) {
            event.accept("DESLIGADO " + session.id);
        }
    }

    @Override
    public void onError(WebSocket connection, Exception exception) {
        event.accept("ERRO WebSocket " + exception.getMessage());
    }

    @Override
    public void onStart() {
        event.accept("PUBSUB_INICIADO " + getAddress().getPort());
    }
}
