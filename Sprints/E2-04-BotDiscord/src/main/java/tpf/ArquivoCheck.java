package tpf;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

public final class ArquivoCheck {
    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
            return;
        }
        Path leader = Path.of(args[0]);
        List<Path> replicas = new ArrayList<>();
        Path failures = null;
        for (int i = 1; i < args.length; i++) {
            Path p = Path.of(args[i]);
            if (p.getFileName().toString().equalsIgnoreCase("falhas.txt")) failures = p;
            else replicas.add(p);
        }

        System.out.println("== ArquivoCheck ==");
        System.out.println("1. Durabilidade");
        long referenceMax = 0;
        Set<Long> registos = new LinkedHashSet<>();
        Path log = leader.resolve("registos.log");
        if (Files.exists(log)) {
            for (String line : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                try {
                    long lsn = Long.parseLong(line.split(";", 2)[0]);
                    registos.add(lsn);
                    referenceMax = Math.max(referenceMax, lsn);
                } catch (NumberFormatException ignored) {}
            }
        }
        System.out.println("LSNs finais presentes: " + registos);

        System.out.println("2. Replicacao final");
        Map<String, Set<String>> actual = new LinkedHashMap<>();
        for (Path replicaDir : replicas) {
            try (var files = Files.list(replicaDir)) {
                files.filter(p -> p.getFileName().toString().endsWith(".bin")
                                && !p.getFileName().toString().startsWith("manifesto"))
                        .forEach(p -> actual.computeIfAbsent(
                                p.getFileName().toString().replace(".bin", ""),
                                k -> new LinkedHashSet<>()).add(replicaDir.getFileName().toString()));
            }
        }
        int under = 0, exact = 0, over = 0;
        for (var entry : actual.entrySet()) {
            int copies = entry.getValue().size();
            if (copies < Wire.R) under++;
            else if (copies == Wire.R) exact++;
            else over++;
            System.out.println(entry.getKey() + ";" + String.join(",", entry.getValue()));
        }
        System.out.println("menosR=" + under + "; exatamenteR=" + exact + "; maisR=" + over);

        System.out.println("3. Ocupacao");
        double sum = 0;
        List<Double> percent = new ArrayList<>();
        for (Path replicaDir : replicas) {
            long used = 0;
            try (var files = Files.list(replicaDir)) {
                used = files.filter(p -> p.getFileName().toString().endsWith(".bin"))
                        .mapToLong(p -> {
                            try { return Files.size(p); } catch (Exception e) { return 0L; }
                        }).sum();
            }
            long quota = 10L * 1024 * 1024;
            double p = quota == 0 ? 0 : used * 100.0 / quota;
            percent.add(p);
            sum += p;
            System.out.println(replicaDir.getFileName() + ";usado=" + used + ";quota=" + quota
                    + ";percentagem=" + String.format(Locale.ROOT, "%.2f", p));
        }
        double mean = percent.isEmpty() ? 0 : sum / percent.size();
        double variance = percent.isEmpty() ? 0 :
                percent.stream().mapToDouble(p -> (p - mean) * (p - mean)).average().orElse(0);
        System.out.println("desvioPadrao=" + String.format(Locale.ROOT, "%.2f", Math.sqrt(variance)));

        System.out.println("4. Reparacoes");
        if (failures != null && Files.exists(failures)) {
            System.out.println(Files.readString(failures, StandardCharsets.UTF_8).trim());
        }

        System.out.println("5. Zero-knowledge");
        Set<String> plaintext = new LinkedHashSet<>();
        if (Files.exists(log)) {
            for (String line : Files.readAllLines(log, StandardCharsets.UTF_8)) {
                String[] fields = line.split(";", 5);
                if (fields.length == 5) {
                    String textB64 = fields[4];
                    try {
                        String text = new String(Base64.getDecoder().decode(textB64), StandardCharsets.UTF_8);
                        for (String word : text.split("\\s+")) {
                            if (word.length() > 8) plaintext.add(word);
                        }
                    } catch (Exception ignored) {}
                }
            }
        }
        int occurrences = 0;
        for (Path replicaDir : replicas) {
            try (var files = Files.walk(replicaDir)) {
                for (Path file : files.filter(Files::isRegularFile).toList()) {
                    byte[] bytes = Files.readAllBytes(file);
                    String content = new String(bytes, StandardCharsets.UTF_8);
                    for (String word : plaintext) {
                        if (content.contains(word)) occurrences++;
                    }
                }
            }
        }
        System.out.println("ocorrenciasTextoClaro=" + occurrences);

        System.out.println("6. Integridade");
        for (Path replicaDir : replicas) {
            Path event = Files.exists(replicaDir.resolve("eventos-" + replicaDir.getFileName() + ".txt"))
                    ? replicaDir.resolve("eventos-" + replicaDir.getFileName() + ".txt") : null;
            if (event == null) {
                try (var files = Files.list(replicaDir.getParent())) {
                    Optional<Path> found = files.filter(p -> p.getFileName().toString()
                            .startsWith("eventos-" + replicaDir.getFileName())).findFirst();
                    if (found.isPresent()) event = found.get();
                }
            }
            if (event != null) System.out.println(replicaDir.getFileName() + ";" +
                    Files.readAllLines(event, StandardCharsets.UTF_8).stream()
                            .filter(line -> line.contains("INTEGRIDADE") || line.contains("POSSE_FALHOU"))
                            .count());
        }
    }
}
