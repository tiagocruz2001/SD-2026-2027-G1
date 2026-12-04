package tpf;

public final class HeartbeatMonitor {
    public enum Estado {
        VIVA, SUSPEITA, MORTA
    }

    private Estado estado = Estado.MORTA;
    private long ultimoHeartbeat;

    public synchronized Estado estado() {
        return estado;
    }

    public synchronized long ultimoHeartbeat() {
        return ultimoHeartbeat;
    }

    public synchronized Estado onHeartbeat(long agora) {
        Estado anterior = estado;
        ultimoHeartbeat = agora;
        estado = Estado.VIVA;
        return anterior;
    }

    public synchronized Estado atualizar(long agora) {
        if (ultimoHeartbeat == 0) {
            return estado;
        }
        long silencio = Math.max(0, agora - ultimoHeartbeat);
        if (silencio >= Wire.MORTA_MS) {
            estado = Estado.MORTA;
        } else if (silencio >= Wire.SUSPEITA_MS) {
            estado = Estado.SUSPEITA;
        } else {
            estado = Estado.VIVA;
        }
        return estado;
    }
}
