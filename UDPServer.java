import java.io.*;
import java.net.*;
import java.time.*;
import java.time.format.*;
import java.util.*;
import java.util.concurrent.*;


public class UDPServer {

    static final int PORT = 9876;
    static final int BUFF_SIZE   = 1024;

    static final ConcurrentHashMap<String, ClientRecord> clients = new ConcurrentHashMap<>();

    static final ExecutorService pool = Executors.newCachedThreadPool();

    static DatagramSocket serverSocket;

    // Log writer
    static PrintWriter logWriter;
    static final Object logLock = new Object();
    static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    public static void main(String[] args) throws Exception {
        logWriter = new PrintWriter(new FileWriter("server_log.txt", true), true);
        serverSocket = new DatagramSocket(PORT);

        log("SERVER is running on UDP port " + PORT);
        System.out.println("[SERVER] Listening on UDP port " + PORT + " ...");

        byte[] buff = new byte[BUFF_SIZE];

        while (true) {
            DatagramPacket packet = new DatagramPacket(buff, buff.length);
            serverSocket.receive(packet);

            byte[] data = Arrays.copyOf(packet.getData(), packet.getLength());
            InetAddress addr = packet.getAddress();
            int         port = packet.getPort();

            pool.execute(() -> handlePacket(data, addr, port));
        }
    }

    static void handlePacket(byte[] data, InetAddress addr, int port) {
        String message  = new String(data).trim();
        String clientKey = addr.getHostAddress() + ":" + port;

        if (message.startsWith("JOIN:")) {
            handleJoin(message.substring(5).trim(), clientKey, addr, port);

        } else if (message.startsWith("CALC:")) {
            handleCalc(message.substring(5).trim(), clientKey, addr, port);

        } else if (message.equalsIgnoreCase("BYE")) {
            handleBye(clientKey, addr, port);

        } else {
            send("ERROR:Unknown command: " + message, addr, port);
        }
    }

    static void handleJoin(String name, String key, InetAddress addr, int port) {
        for (ClientRecord r : clients.values()) {
            if (r.name.equals(name)) {
                send("ERROR:Name already in use", addr, port);
                return;
            }
        }
        ClientRecord rec = new ClientRecord(name, addr.getHostAddress(), LocalDateTime.now());
        clients.put(key, rec);
        log("JOIN  | " + name + " registered from " + key);
        send("ACK:" + name, addr, port);
    }

    static void handleCalc(String expr, String key, InetAddress addr, int port) {
        ClientRecord rec = clients.get(key);
        String name = (rec != null) ? rec.name : key;

        log("CALC  | " + name + " sent: " + expr);
        String result = MathCalculator.evaluate(expr);
        log("RESULT| " + name + " => " + expr + " = " + result);
        send("RESULT:" + result, addr, port);
    }

    static void handleBye(String key, InetAddress addr, int port) {
        ClientRecord rec = clients.remove(key);
        if (rec != null) {
            log("BYE   | " + rec.name + " disconnected. Session: " + rec.duration());
        } else {
            log("BYE   | Unknown client " + key + " disconnected.");
        }
        send("BYE", addr, port);
    }

    static void send(String message, InetAddress addr, int port) {
        try {
            byte[] data = message.getBytes();
            DatagramPacket pkt = new DatagramPacket(data, data.length, addr, port);
            serverSocket.send(pkt);
        } catch (IOException e) {
            log("ERROR | Failed to send to " + addr + ":" + port + " – " + e.getMessage());
        }
    }

    static void log(String msg) {
        String line = "[" + LocalDateTime.now().format(FMT) + "] " + msg;
        System.out.println(line);
        synchronized (logLock) { logWriter.println(line); }
    }

    static class ClientRecord {
        String        name;
        String        ip;
        LocalDateTime connectTime;

        ClientRecord(String name, String ip, LocalDateTime connectTime) {
            this.name        = name;
            this.ip          = ip;
            this.connectTime = connectTime;
        }

        String duration() {
            Duration d = Duration.between(connectTime, LocalDateTime.now());
            return d.toMinutes() + "m " + d.toSecondsPart() + "s";
        }
    }
}
