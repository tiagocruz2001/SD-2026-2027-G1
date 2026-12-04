package tpf;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public final class Placement {
    public record Candidate(String id, long livre) { }

    private record Score(String id, double score) { }

    private Placement() { }

    public static List<String> choose(String chunkId, long tamanho, int count,
            List<Candidate> vivas, Set<String> exclude) {
        if (chunkId == null || tamanho < 0 || count < 0) {
            throw new IllegalArgumentException("Argumentos de colocacao invalidos");
        }
        Set<String> excluded = exclude == null ? Set.of() : new HashSet<>(exclude);
        List<Score> scores = new ArrayList<>();
        for (Candidate replica : vivas) {
            if (excluded.contains(replica.id())
                    || replica.livre() < tamanho + Wire.MARGEM_BYTES) {
                continue;
            }
            double u = uniform(chunkId + "|" + replica.id());
            double score = Math.pow(replica.livre(), Wire.ALFA) / -Math.log(u);
            scores.add(new Score(replica.id(), score));
        }
        scores.sort(Comparator.comparingDouble(Score::score).reversed().thenComparing(Score::id));
        return scores.stream().limit(count).map(Score::id).toList();
    }

    private static double uniform(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(value.getBytes(StandardCharsets.UTF_8));
            long first53 = ByteBuffer.wrap(digest).getLong() >>> 11;
            return (first53 + 0.5d) / 0x1.0p53;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponivel", e);
        }
    }
}
