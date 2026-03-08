import com.rabbitmq.client.*;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.CountDownLatch;

public class TreeDiffusion {

    private static final String HOST = "seal.lmq.cloudamqp.com";
    private static final int PORT = 5672;
    private static final String USERNAME = "pivwqphw";
    private static final String PASSWORD = "PWd3oPyJh8GQC2awGmRYBPmqDZ_YrGeX";
    private static final String VHOST = "pivwqphw";

    enum Mode {
        SIMPLE,
        ACK
    }

    static class NodeRuntime {
        private final int id;
        private final List<Integer> neighbors;
        private final Channel channel;
        private final Mode mode;
        private final CountDownLatch finishedLatch;

        private boolean seenDiffusion = false;
        private int parent = -1;
        private int pendingAcks = 0;

        NodeRuntime(int id, List<Integer> neighbors, Connection connection, Mode mode,
                    CountDownLatch finishedLatch) throws Exception {
            this.id = id;
            this.neighbors = neighbors;
            this.channel = connection.createChannel();
            this.mode = mode;
            this.finishedLatch = finishedLatch;
        }

        private String queueName(int from, int to) {
            return "q_" + from + "_" + to;
        }

        private void sendTo(int neighbor, String msg) throws Exception {
            String q = queueName(id, neighbor);
            channel.basicPublish("", q, null, msg.getBytes(StandardCharsets.UTF_8));
            System.out.println("[Node " + id + "] sent to node " + neighbor + " on " + q + " : " + msg);
        }

        private void handleDiffuse(int fromNeighbor, String payload) throws Exception {
            System.out.println("[Node " + id + "] received DIFFUSE from node " + fromNeighbor + " : " + payload);

            if (seenDiffusion) {
                // In a tree this should not normally happen, but ignore duplicates safely.
                System.out.println("[Node " + id + "] already saw diffusion, ignoring duplicate.");
                return;
            }

            seenDiffusion = true;
            parent = fromNeighbor;

            List<Integer> children = new ArrayList<>();
            for (int n : neighbors) {
                if (n != parent) {
                    children.add(n);
                }
            }

            if (mode == Mode.SIMPLE) {
                for (int child : children) {
                    sendTo(child, "DIFFUSE:" + payload);
                }
                return;
            }

            // ACK mode
            pendingAcks = children.size();

            for (int child : children) {
                sendTo(child, "DIFFUSE:" + payload);
            }

            // Leaf case: no children, acknowledge immediately to parent
            if (pendingAcks == 0) {
                sendTo(parent, "ACK");
            }
        }

        private void handleAck(int fromNeighbor) throws Exception {
            System.out.println("[Node " + id + "] received ACK from node " + fromNeighbor);

            if (mode != Mode.ACK) {
                return;
            }

            pendingAcks--;

            if (pendingAcks == 0) {
                if (parent == -1) {
                    // Root has received all ACKs
                    System.out.println("[Node " + id + "] diffusion with acknowledgements completed.");
                    finishedLatch.countDown();
                } else {
                    sendTo(parent, "ACK");
                }
            }
        }

        public void startConsumers() throws Exception {
            for (int neighbor : neighbors) {
                String inQueue = queueName(neighbor, id);
                channel.queueDeclare(inQueue, false, false, false, null);

                DeliverCallback callback = (consumerTag, delivery) -> {
                    String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    try {
                        if (msg.startsWith("DIFFUSE:")) {
                            String payload = msg.substring("DIFFUSE:".length());
                            handleDiffuse(neighbor, payload);
                        } else if (msg.equals("ACK")) {
                            handleAck(neighbor);
                        } else {
                            System.out.println("[Node " + id + "] unknown message: " + msg);
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                };

                channel.basicConsume(inQueue, true, callback, consumerTag -> {});
            }

            System.out.println("[Node " + id + "] started. Neighbors = " + neighbors);
        }

        public void startDiffusionAsRoot(String payload) throws Exception {
            System.out.println("[Node " + id + "] is root, starting diffusion with payload: " + payload);

            seenDiffusion = true;
            parent = -1;

            if (mode == Mode.SIMPLE) {
                for (int neighbor : neighbors) {
                    sendTo(neighbor, "DIFFUSE:" + payload);
                }
                System.out.println("[Node " + id + "] simple diffusion launched.");
                finishedLatch.countDown();
                return;
            }

            // ACK mode
            pendingAcks = neighbors.size();

            for (int neighbor : neighbors) {
                sendTo(neighbor, "DIFFUSE:" + payload);
            }

            if (pendingAcks == 0) {
                System.out.println("[Node " + id + "] root has no neighbors, diffusion finished immediately.");
                finishedLatch.countDown();
            }
        }
    }

    private static int[][] readMatrix(String filePath) throws Exception {
        List<int[]> rows = new ArrayList<>();

        try (BufferedReader br = new BufferedReader(new FileReader(filePath))) {
            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                String[] parts = line.split("\\s+");
                int[] row = new int[parts.length];
                for (int i = 0; i < parts.length; i++) {
                    row[i] = Integer.parseInt(parts[i]);
                }
                rows.add(row);
            }
        }

        int n = rows.size();
        if (n == 0) {
            throw new IllegalArgumentException("Matrix file is empty.");
        }

        int[][] matrix = new int[n][n];
        for (int i = 0; i < n; i++) {
            if (rows.get(i).length != n) {
                throw new IllegalArgumentException("Matrix must be square.");
            }
            matrix[i] = rows.get(i);
        }

        return matrix;
    }

    private static void validateTree(int[][] matrix) {
        int n = matrix.length;

        for (int i = 0; i < n; i++) {
            if (matrix[i][i] != 0) {
                throw new IllegalArgumentException("Diagonal must be 0.");
            }
            for (int j = 0; j < n; j++) {
                if (matrix[i][j] != 0 && matrix[i][j] != 1) {
                    throw new IllegalArgumentException("Matrix entries must be 0 or 1.");
                }
                if (matrix[i][j] != matrix[j][i]) {
                    throw new IllegalArgumentException("Matrix must be symmetric.");
                }
            }
        }

        int edges = 0;
        for (int i = 0; i < n; i++) {
            for (int j = i + 1; j < n; j++) {
                if (matrix[i][j] == 1) edges++;
            }
        }

        if (edges != n - 1) {
            throw new IllegalArgumentException("Not a tree: number of edges must be n-1.");
        }

        boolean[] visited = new boolean[n];
        Queue<Integer> q = new LinkedList<>();
        q.add(0);
        visited[0] = true;
        int count = 0;

        while (!q.isEmpty()) {
            int u = q.poll();
            count++;
            for (int v = 0; v < n; v++) {
                if (matrix[u][v] == 1 && !visited[v]) {
                    visited[v] = true;
                    q.add(v);
                }
            }
        }

        if (count != n) {
            throw new IllegalArgumentException("Not a tree: graph is not connected.");
        }
    }

    private static Map<Integer, List<Integer>> buildAdjacency(int[][] matrix) {
        Map<Integer, List<Integer>> adj = new HashMap<>();
        int n = matrix.length;

        for (int i = 0; i < n; i++) {
            adj.put(i, new ArrayList<>());
            for (int j = 0; j < n; j++) {
                if (matrix[i][j] == 1) {
                    adj.get(i).add(j);
                }
            }
        }

        return adj;
    }

    private static String queueName(int from, int to) {
        return "q_" + from + "_" + to;
    }

    private static void declareQueues(Channel setupChannel, int[][] matrix) throws Exception {
        int n = matrix.length;

        for (int i = 0; i < n; i++) {
            for (int j = i + 1; j < n; j++) {
                if (matrix[i][j] == 1) {
                    setupChannel.queueDeclare(queueName(i, j), false, false, false, null);
                    setupChannel.queueDeclare(queueName(j, i), false, false, false, null);

                    System.out.println("Declared queues: " + queueName(i, j) + " and " + queueName(j, i));
                }
            }
        }
    }

    private static void printTopology(Map<Integer, List<Integer>> adj) {
        System.out.println("\nTree topology:");
        for (Map.Entry<Integer, List<Integer>> e : adj.entrySet()) {
            System.out.println("Node " + e.getKey() + " -> " + e.getValue());
        }
        System.out.println();
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.out.println("Usage: java TreeDiffusion <matrix-file> <root-node> <simple|ack> [message]");
            System.out.println("Example simple: java TreeDiffusion tree.txt 0 simple hello");
            System.out.println("Example ack   : java TreeDiffusion tree.txt 0 ack hello");
            return;
        }

        String matrixFile = args[0];
        int root = Integer.parseInt(args[1]);
        Mode mode = args[2].equalsIgnoreCase("ack") ? Mode.ACK : Mode.SIMPLE;
        String payload = args.length == 4 ? args[3] : "hello";

        int[][] matrix = readMatrix(matrixFile);
        validateTree(matrix);

        if (root < 0 || root >= matrix.length) {
            throw new IllegalArgumentException("Root node out of range.");
        }

        Map<Integer, List<Integer>> adj = buildAdjacency(matrix);
        printTopology(adj);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setVirtualHost(VHOST);

        Connection connection = factory.newConnection();

        Channel setupChannel = connection.createChannel();
        declareQueues(setupChannel, matrix);

        CountDownLatch finishedLatch = new CountDownLatch(1);

        List<NodeRuntime> nodes = new ArrayList<>();
        for (int i = 0; i < matrix.length; i++) {
            NodeRuntime node = new NodeRuntime(i, adj.get(i), connection, mode, finishedLatch);
            node.startConsumers();
            nodes.add(node);
        }

        Thread.sleep(1000);
        nodes.get(root).startDiffusionAsRoot(payload);

        if (mode == Mode.SIMPLE) {
            System.out.println("\nSimple diffusion started. All reachable nodes should receive the message once.");
            finishedLatch.await();
            Thread.sleep(1500);
            System.out.println("Simple diffusion demonstration finished.");
        } else {
            System.out.println("\nWaiting for acknowledgement wave to return to the root...");
            finishedLatch.await();
            Thread.sleep(1000);
            System.out.println("Diffusion with acknowledgements finished.");
        }

        connection.close();
    }
}