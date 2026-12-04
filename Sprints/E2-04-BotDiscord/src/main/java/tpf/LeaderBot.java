package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.interactions.commands.build.SubcommandData;
import net.dv8tion.jda.api.requests.GatewayIntent;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Instant;
import java.util.Base64;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class LeaderBot extends ListenerAdapter {

    private static final String CANAL_ARQUIVO = "arquivo";
    private static final String PAPEL_ADMIN = "admin-arquivo";
    private static final Set<String> CMDS_ADMIN =
            Set.of("config", "replica-token", "replica-remover", "rajada");
    private final Path logPath = Path.of("registos.log");
    private final Path eventosPath = Path.of("eventos-lider.txt");
    private final Path masterKeyPath = Path.of("master.key");
    private final Path seladosPath = Path.of("selados");
    private final Path replicasPath = Path.of("replicas.txt");
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();
    private final ReplicaRegistry replicas;
    private final Catalog catalog;
    private final PubSubHub hub;
    private Reconciler reconciler;
    private Recovery recovery;
    private final Map<String, Integer> manifestVersions = new HashMap<>();
    private final Map<String, ChunkTransfer> transfers = new HashMap<>();
    private byte[] masterKey;
    private long ultimoLsn;
    private Chunk chunkAberto;

    private static final class ChunkTransfer {
        private final String chunkId;
        private final byte[] header;
        private final byte[] bin;
        private final long lsnDe;
        private final long lsnAte;
        private final Set<String> tried = new HashSet<>();
        private final Set<String> acknowledged = new HashSet<>();
        private final Map<String, Long> pending = new HashMap<>();
        private int round;

        private ChunkTransfer(String chunkId, byte[] header, byte[] bin, long lsnDe, long lsnAte) {
            this.chunkId = chunkId;
            this.header = header;
            this.bin = bin;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
        }
    }

    public LeaderBot() throws IOException {
        masterKey = carregarOuCriarMasterKey();
        Files.createDirectories(seladosPath);
        ultimoLsn = lerUltimoLsn();
        replicas = new ReplicaRegistry(this::eventoLider);
        catalog = new Catalog(Path.of("catalogo.txt"));
        hub = new PubSubHub(Wire.PORTO, replicasPath, this::onReplicaMessage, this::eventoLider);
        reconciler = new Reconciler(catalog, replicas, hub, seladosPath,
                Path.of("desafios.txt"), eventosPath, masterKey, this::eventoLider);
        recovery = new Recovery(catalog, replicas, hub, masterKey, this::eventoLider);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> scheduler.shutdownNow()));
    }

    public static void main(String[] args) throws Exception {
        String token = System.getenv("DISCORD_TOKEN");
        String guildId = System.getenv("GUILD_ID");
        if (token == null || token.isBlank() || guildId == null || guildId.isBlank()) {
            System.err.println("Define as variáveis de ambiente DISCORD_TOKEN e GUILD_ID.");
            System.exit(1);
        }

        LeaderBot leader = new LeaderBot();
        leader.startHub();
        JDA jda = JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT)
                .addEventListeners(leader)
                .build()
                .awaitReady();

        Guild guild = jda.getGuildById(guildId);
        if (guild == null) {
            System.err.println("Servidor não encontrado. O bot foi convidado? GUILD_ID correto?");
            System.exit(1);
        }

        guild.updateCommands().addCommands(
                Commands.slash("registar", "Regista um texto no arquivo")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Mostra o estado do arquivo"),
                Commands.slash("config", "Configuração do arquivo (admin)")
                        .addSubcommands(new SubcommandData("r", "Define o nº de réplicas")
                                .addOptions(new net.dv8tion.jda.api.interactions.commands.build.OptionData(
                                        OptionType.INTEGER, "n", "Número de réplicas", true)
                                        .setMinValue(1))),
                Commands.slash("recuperar", "Recupera registos num intervalo")
                        .addOption(OptionType.INTEGER, "de", "Primeiro registo", true)
                        .addOption(OptionType.INTEGER, "ate", "Último registo", true),
                Commands.slash("replica-token", "Gera token de réplica (admin)"),
                Commands.slash("replica-remover", "Remove uma réplica (admin)")
                        .addOption(OptionType.STRING, "id", "ID da réplica", true),
                Commands.slash("rajada", "Envia uma rajada de pedidos (admin)")
                        .addOption(OptionType.INTEGER, "n", "Número de pedidos", true)
                        .addOption(OptionType.INTEGER, "intervaloms", "Intervalo em ms", true)
        ).queue();

        System.out.println("LeaderBot online e comandos registados.");
    }

    @Override
    public void onSlashCommandInteraction(SlashCommandInteractionEvent e) {
        String cmd = e.getName();

        if (CMDS_ADMIN.contains(cmd) && !isAdmin(e.getMember())) {
            e.reply("`/" + cmd + "` é restrito a membros com o papel `" + PAPEL_ADMIN + "`.")
                    .setEphemeral(true).queue();
            return;
        }

        switch (cmd) {
            case "registar" -> {
                String texto = e.getOption("texto").getAsString();
                String autor = e.getUser().getName();
                long lsn = registar(autor, "comando", texto);
                e.reply("Registo atribuído: LSN " + lsn).queue();
            }

            case "estado" -> e.reply(estado()).setEphemeral(true).queue();

            case "config" -> {
                if (!"r".equals(e.getSubcommandName())) {
                    erro(e, "Subcomando inválido. Usa `/config r <n>`.");
                    return;
                }
                long n = e.getOption("n").getAsLong();
                if (n < 1) {
                    erro(e, "`n` tem de ser um inteiro ≥ 1.");
                    return;
                }
                Wire.R = (int) n;
                e.reply("`/config r` recebido: R=" + n).queue();
            }

            case "recuperar" -> {
                long de = e.getOption("de").getAsLong();
                long ate = e.getOption("ate").getAsLong();
                if (de < 1 || ate < de) {
                    erro(e, "Intervalo inválido: `de` deve ser ≥ 1 e ≤ `ate` (recebi de=" + de + ", ate=" + ate + ").");
                    return;
                }
                List<Registo> registos = recovery.recuperar(de, ate);
                if (registos.isEmpty()) {
                    e.reply("Nenhum registo recuperado no intervalo " + de + "-" + ate).queue();
                } else {
                    String texto = registos.stream()
                            .map(r -> r.getLsn() + ";" + r.getAutor() + ";" + r.getTexto())
                            .reduce((a, b) -> a + "\n" + b).orElse("");
                    e.reply(texto.length() <= 1900 ? texto : "Recuperados " + registos.size()
                            + " registos (LSN " + registos.get(0).getLsn() + "-"
                            + registos.get(registos.size() - 1).getLsn() + ").").queue();
                }
            }

            case "replica-token" -> e.reply(hub.gerarToken())
                    .setEphemeral(true).queue();

            case "replica-remover" -> {
                String id = e.getOption("id").getAsString().trim();
                if (id.isEmpty()) {
                    erro(e, "O `id` não pode estar vazio.");
                    return;
                }
                try {
                    synchronized (transfers) {
                        hub.removerReplica(id);
                        replicas.remover(id);
                    }
                    e.reply("Réplica `" + id + "` removida do registo.").setEphemeral(true).queue();
                } catch (IOException ex) {
                    erro(e, "Não foi possível persistir a remoção: " + ex.getMessage());
                }
            }

            case "rajada" -> {
                long n = e.getOption("n").getAsLong();
                long intervalo = e.getOption("intervaloms").getAsLong();
                if (n < 1 || intervalo < 0) {
                    erro(e, "`n` deve ser ≥ 1 e `intervaloMs` ≥ 0.");
                    return;
                }
                long ultimo = 0;
                for (long i = 1; i <= n; i++) {
                    ultimo = registar("rajada", CANAL_ARQUIVO,
                            "mensagem sintetica " + i);
                    if (intervalo > 0 && i < n) {
                        try {
                            Thread.sleep(intervalo);
                        } catch (InterruptedException ex) {
                            Thread.currentThread().interrupt();
                            erro(e, "Rajada interrompida.");
                            return;
                        }
                    }
                }
                e.reply("Rajada concluída: " + n + " registos, último LSN " + ultimo).queue();
            }

            default -> erro(e, "Comando desconhecido.");
        }
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent e) {
        if (e.getAuthor().isBot()) return;
        if (!e.isFromGuild()) return;
        if (!e.getChannel().getName().equals(CANAL_ARQUIVO)) return;

        String texto = e.getMessage().getContentRaw();
        long lsn = registar(e.getAuthor().getName(), CANAL_ARQUIVO, texto);
        e.getMessage().reply("Registado com LSN " + lsn).queue();
    }

    public synchronized long registar(String autor, String canal, String texto) {
        if (texto == null) {
            throw new IllegalArgumentException("Texto não pode ser nulo");
        }

        long lsn = ultimoLsn + 1;
        Instant instante = Instant.now();
        Registo registo = new Registo(lsn, instante, autor, canal, texto);

        String textoBase64 = Base64.getEncoder()
                .encodeToString(texto.getBytes(StandardCharsets.UTF_8));
        String linha = lsn + ";" + instante + ";" + autor + ";" + canal + ";" + textoBase64;
        appendDuravel(logPath, linha);

        ultimoLsn = lsn;
        appendDuravel(eventosPath, instante + ";REGISTO;" + lsn);

        if (chunkAberto == null) {
            chunkAberto = new Chunk();
        }
        Chunk atual = chunkAberto;
        atual.add(registo);

        if (atual.getSerializedSize() >= Wire.CHUNK_MAX_BYTES) {
            selarChunk(atual);
        } else {
            agendarSelagem(atual);
        }

        return lsn;
    }

    private synchronized void agendarSelagem(Chunk chunk) {
        if (chunk.getCriadoEmMs() == 0) {
            return;
        }
        if (!chunk.consumeTimerScheduled()) {
            return;
        }
        scheduler.schedule(() -> {
            synchronized (this) {
                if (chunkAberto != chunk) {
                    return;
                }
                long elapsed = System.currentTimeMillis() - chunk.getCriadoEmMs();
                if (elapsed >= Wire.SELAGEM_MS) {
                    selarChunk(chunk);
                }
            }
        }, Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
    }

    private synchronized void selarChunk(Chunk chunk) {
        if (chunkAberto != chunk || chunk.isEmpty()) {
            return;
        }

        List<Registo> registos = chunk.getRegistos();
        byte[] padded = chunk.serialize();
        Sealed sealed = ChunkCrypto.sealPaddedChunk(padded, masterKey);

        Path bin = seladosPath.resolve(sealed.getChunkId() + ".bin");
        Path hdr = seladosPath.resolve(sealed.getChunkId() + ".hdr");
        writeDuravel(bin, sealed.getCipherText());
        String header = sealed.getKeyVersion() + ";"
                + ChunkCrypto.encodeBase64(sealed.getSalt()) + ";"
                + ChunkCrypto.encodeBase64(sealed.getNonce());
        appendDuravel(hdr, header);
        reconciler.precalcularDesafios(sealed);
        reconciler.marcarCatalogoAlterado();

        appendDuravel(eventosPath,
                Instant.now() + ";SELADO;"
                        + sealed.getChunkId() + ";LSN "
                        + registos.get(0).getLsn() + "-" + registos.get(registos.size() - 1).getLsn()
                        + ";tamanho " + sealed.getCipherText().length);

        chunkAberto = null;
        iniciarReplicacao(sealed, registos.get(0).getLsn(),
                registos.get(registos.size() - 1).getLsn(), header.getBytes(StandardCharsets.UTF_8));
    }

    private void startHub() {
        hub.start();
        reconciler.start();
        if (!Files.exists(Path.of("catalogo.txt")) && Files.exists(masterKeyPath)) {
            scheduler.submit(() -> {
                try {
                    recovery.recuperarTudo(Path.of("."), reconciler);
                } catch (IOException e) {
                    eventoLider("ERRO recuperacao total " + e.getMessage());
                }
            });
        }
        scheduler.scheduleAtFixedRate(() -> replicas.atualizarEstados(System.currentTimeMillis()),
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
    }

    private void onReplicaMessage(String authenticatedId, String message) {
        String[] fields = message.split(";", -1);
        try {
            switch (fields[0]) {
                case "HB" -> {
                    if ((fields.length != 4 && fields.length != 5) || !authenticatedId.equals(fields[1])) {
                        throw new IllegalArgumentException("HB sem correspondencia com replica autenticada");
                    }
                    synchronized (transfers) {
                        replicas.onHeartbeat(authenticatedId, Long.parseLong(fields[2]),
                                Long.parseLong(fields[3]), System.currentTimeMillis());
                    }
                }
                case "INVENTARIO" -> {
                    if (fields.length < 3 || !authenticatedId.equals(fields[1])) {
                        throw new IllegalArgumentException("INVENTARIO invalido");
                    }
                    int nIndex = fields.length >= 5 ? 3 : 2;
                    int idsIndex = fields.length >= 5 ? 4 : 2;
                    String[] ids = fields.length > idsIndex && !fields[idsIndex].isBlank()
                            ? fields[idsIndex].split(",") : new String[0];
                    eventoLider("INVENTARIO " + authenticatedId + " " + String.join(",", ids));
                    reconciler.onInventario(authenticatedId, ids);
                }
                case "ACK" -> processarAck(authenticatedId, fields);
                case "DATA" -> processarData(authenticatedId, fields);
                case "POSSE" -> {
                    if (fields.length == 4) reconciler.onPosse(authenticatedId, fields[2], fields[3]);
                }
                case "MANIFESTO" -> processarManifesto(authenticatedId, fields);
                default -> throw new IllegalArgumentException("Mensagem de replica desconhecida");
            }
        } catch (RuntimeException | IOException e) {
            eventoLider("ERRO " + authenticatedId + " " + e.getMessage());
        }
    }

    private void processarData(String authenticatedId, String[] fields) {
        if (fields.length != 8) {
            eventoLider("DATA-REJEITADO " + authenticatedId);
            return;
        }
        try {
            int versao = Integer.parseInt(fields[4]);
            byte[] salt = ChunkCrypto.decodeBase64(fields[5]);
            byte[] nonce = ChunkCrypto.decodeBase64(fields[6]);
            byte[] dados = Base64.getDecoder().decode(fields[7]);
            recovery.onData(authenticatedId, fields[2], fields[3], versao,
                    salt, nonce, dados);
            reconciler.onData(authenticatedId, fields[2], fields[3], versao,
                    salt, nonce, dados);
        } catch (RuntimeException | IOException e) {
            eventoLider("DATA-REJEITADO " + authenticatedId + " " + e.getMessage());
        }
    }

    private void processarManifesto(String authenticatedId, String[] fields) {
        if (fields.length != 7) return;
        try {
            int versao = Integer.parseInt(fields[1]);
            manifestVersions.put(authenticatedId, versao);
            recovery.onManifesto(versao, Base64.getDecoder().decode(fields[6]),
                    ChunkCrypto.decodeBase64(fields[4]),
                    ChunkCrypto.decodeBase64(fields[5]));
        } catch (RuntimeException e) {
            eventoLider("MANIFESTO-REJEITADO " + authenticatedId);
        }
    }

    private void processarAck(String authenticatedId, String[] fields) throws IOException {
        if (fields.length != 4) {
            throw new IllegalArgumentException("ACK mal formado");
        }
        String claimedId = fields[1];
        String chunkId = fields[2];
        if (!authenticatedId.equals(claimedId)) {
            eventoLider("ACK-REJEITADO " + chunkId + " " + authenticatedId + " id divergente");
            return;
        }
        if (!chunkId.matches("[0-9a-f]{64}")
                || !Files.exists(seladosPath.resolve(chunkId + ".bin"))
                || !ChunkCrypto.sha256Hex(Files.readAllBytes(seladosPath.resolve(chunkId + ".bin"))).equals(fields[3])
                || !chunkId.equals(fields[3])) {
            eventoLider("ACK-REJEITADO " + chunkId + " " + authenticatedId + " hash divergente");
            return;
        }

        ChunkTransfer transfer;
        synchronized (transfers) {
            transfer = transfers.get(chunkId);
            if (transfer == null || !transfer.pending.containsKey(authenticatedId)
                    || transfer.acknowledged.contains(authenticatedId)) {
                eventoLider("ACK-REJEITADO " + chunkId + " " + authenticatedId + " STORE nao pendente");
                return;
            }
            long size = transfer.pending.get(authenticatedId);
            if (!replicas.temReserva(authenticatedId, size)) {
                eventoLider("ACK-REJEITADO " + chunkId + " " + authenticatedId + " reserva ausente");
                return;
            }
            catalog.confirmar(chunkId, authenticatedId);
            reconciler.marcarCatalogoAlterado();
            if (!replicas.confirmarReserva(authenticatedId, size)) {
                throw new IllegalStateException("Reserva desapareceu durante a confirmacao do ACK");
            }
            transfer.pending.remove(authenticatedId);
            transfer.acknowledged.add(authenticatedId);
        }
        eventoLider("ACK " + chunkId + " " + authenticatedId);
        EntradaCatalogo entry = catalog.get(chunkId);
        if (entry != null && entry.estado() == EntradaCatalogo.Estado.DURAVEL) {
            eventoLider("DURAVEL " + chunkId);
        }
    }

    private void iniciarReplicacao(Sealed sealed, long lsnDe, long lsnAte, byte[] header) {
        try {
            byte[] bin = sealed.getCipherText();
            EntradaCatalogo entry = new EntradaCatalogo(sealed.getChunkId(), lsnDe, lsnAte,
                    bin.length, Set.of(), EntradaCatalogo.Estado.SELADO);
            catalog.adicionar(entry);
            ChunkTransfer transfer = new ChunkTransfer(sealed.getChunkId(), header, bin, lsnDe, lsnAte);
            synchronized (transfers) {
                transfers.put(transfer.chunkId, transfer);
            }
            enviarRonda(transfer);
        } catch (IOException e) {
            eventoLider("ERRO catalogo " + sealed.getChunkId() + " " + e.getMessage());
        }
    }

    private void enviarRonda(ChunkTransfer transfer) {
        List<ReplicaRegistry.Replica> selected;
        synchronized (transfers) {
            if (transfer.acknowledged.size() >= Wire.R || transfer.round >= Wire.MAX_RONDAS) {
                if (transfer.acknowledged.size() < Wire.R) {
                    eventoLider("SUBREPLICADO " + transfer.chunkId + " "
                            + transfer.acknowledged.size() + "/" + Wire.R);
                }
                return;
            }
            int needed = Wire.R - transfer.acknowledged.size();
            selected = replicas.reserveAndChoose(transfer.chunkId, transfer.bin.length, needed, transfer.tried);
            transfer.round++;
            eventoLider("RONDA " + transfer.chunkId + " " + transfer.round);
            if (selected.size() < needed) {
                eventoLider("SUBREPLICADO " + transfer.chunkId + " "
                        + (transfer.acknowledged.size() + selected.size()) + "/" + Wire.R);
            }
            for (ReplicaRegistry.Replica replica : selected) {
                transfer.tried.add(replica.id());
                transfer.pending.put(replica.id(), (long) transfer.bin.length);
            }
        }

        String headerB64 = Base64.getEncoder().encodeToString(transfer.header);
        String binB64 = Base64.getEncoder().encodeToString(transfer.bin);
        for (ReplicaRegistry.Replica replica : selected) {
            eventoLider("STORE " + transfer.chunkId + " -> " + replica.id());
            hub.publish(Wire.replicaTopic(replica.id()),
                    "STORE;" + transfer.chunkId + ";" + headerB64 + ";" + binB64);
        }
        scheduler.schedule(() -> timeoutRonda(transfer), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void timeoutRonda(ChunkTransfer transfer) {
        synchronized (transfers) {
            for (Map.Entry<String, Long> entry : transfer.pending.entrySet()) {
                replicas.libertar(entry.getKey(), entry.getValue());
            }
            transfer.pending.clear();
            if (transfer.acknowledged.size() >= Wire.R || transfer.round >= Wire.MAX_RONDAS) {
                if (transfer.acknowledged.size() < Wire.R) {
                    eventoLider("SUBREPLICADO " + transfer.chunkId + " "
                            + transfer.acknowledged.size() + "/" + Wire.R);
                }
                return;
            }
        }
        enviarRonda(transfer);
    }

    private String estado() {
        StringBuilder text = new StringBuilder("Réplicas:\n");
        for (ReplicaRegistry.Replica replica : replicas.snapshot()) {
            text.append(replica.id()).append(": ").append(replica.estado())
                    .append(" — ").append(replica.usados()).append("/")
                    .append(replica.quota()).append(" bytes usados\n");
        }
        int sealed = 0;
        int durable = 0;
        int underReplicated = 0;
        int exact = 0;
        int over = 0;
        for (EntradaCatalogo entry : catalog.entradas()) {
            if (entry.estado() == EntradaCatalogo.Estado.DURAVEL) durable++;
            else sealed++;
            if (entry.replicas().size() < Wire.R) underReplicated++;
            else if (entry.replicas().size() == Wire.R) exact++;
            else over++;
        }
        return text.append("\nChunks SELADO=").append(sealed)
                .append("; DURAVEL=").append(durable)
                .append("; menosR=").append(underReplicated)
                .append("; exatamenteR=").append(exact)
                .append("; maisR=").append(over)
                .append("; manifesto=").append(reconciler.manifestoVersao())
                .append("; reparacoes=").append(reconciler.reparacoesEmCurso()).toString();
    }

    private void eventoLider(String message) {
        appendDuravel(eventosPath, Instant.now() + ";" + message);
    }

    private byte[] carregarOuCriarMasterKey() throws IOException {
        if (Files.exists(masterKeyPath)) {
            byte[] key = Files.readAllBytes(masterKeyPath);
            if (key.length != 32) {
                throw new IllegalArgumentException("master.key existe mas não tem 32 bytes");
            }
            return key;
        }

        byte[] key = new byte[32];
        java.security.SecureRandom secureRandom = new java.security.SecureRandom();
        secureRandom.nextBytes(key);

        try (FileChannel channel = FileChannel.open(masterKeyPath,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE,
                StandardOpenOption.TRUNCATE_EXISTING)) {
            channel.write(ByteBuffer.wrap(key));
            channel.force(true);
        }

        try {
            Set<PosixFilePermission> ownerOnly = PosixFilePermissions.fromString("rw-------");
            Files.setPosixFilePermissions(masterKeyPath, ownerOnly);
        } catch (UnsupportedOperationException | SecurityException ignored) {
            // Permissões POSIX não estão disponíveis neste sistema operativo.
        }
        return key;
    }

    private long lerUltimoLsn() throws IOException {
        if (!Files.exists(logPath)) {
            return 0;
        }
        long ultimo = 0;
        for (String linha : Files.readAllLines(logPath, StandardCharsets.UTF_8)) {
            if (linha.isBlank()) continue;
            String[] partes = linha.split(";", 5);
            if (partes.length > 0) {
                try {
                    ultimo = Long.parseLong(partes[0].trim());
                } catch (NumberFormatException ignored) {
                    // Linhas inválidas não alteram a recuperação do último LSN.
                }
            }
        }
        return ultimo;
    }

    private static void appendDuravel(Path path, String line) {
        byte[] bytes = (line + System.lineSeparator()).getBytes(StandardCharsets.UTF_8);
        try (FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            ByteBuffer buffer = ByteBuffer.wrap(bytes);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        } catch (IOException e) {
            throw new IllegalStateException("Falha a gravar " + path, e);
        }
    }

    private static void writeDuravel(Path path, byte[] data) {
        try (FileChannel channel = FileChannel.open(path,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE)) {
            ByteBuffer buffer = ByteBuffer.wrap(data);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        } catch (IOException e) {
            throw new IllegalStateException("Falha a gravar " + path, e);
        }
    }

    private static boolean isAdmin(Member m) {
        return m != null && m.getRoles().stream().anyMatch(r -> r.getName().equals(PAPEL_ADMIN));
    }

    private static void erro(SlashCommandInteractionEvent e, String msg) {
        e.reply(msg).setEphemeral(true).queue();
    }
}