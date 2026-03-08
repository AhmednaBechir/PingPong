import com.rabbitmq.client.*;

import java.io.BufferedReader;
import java.io.FileReader;
import java.nio.charset.StandardCharsets;
import java.util.*;

public class TreeWithRabbitMQ {

    private static final String HOST = "seal.lmq.cloudamqp.com";
    private static final int PORT = 5672;
    private static final String USERNAME = "pivwqphw";
    private static final String PASSWORD = "PWd3oPyJh8GQC2awGmRYBPmqDZ_YrGeX";
    private static final String VHOST = "pivwqphw";

    static class NodeRuntime {
        private final int id;
        private final List<Integer> neighbors;
        private final Connection connection;
        private final Channel channel;

        NodeRuntime(int id, List<Integer> neighbors, Connection connection) throws Exception {
            this.id = id;
            this.neighbors = neighbors;
            this.connection = connection;
            this.channel = connection.createChannel();
        }

        private String queueName(int from, int to) {
            return "q_" + from + "_" + to;
        }

        public void start() throws Exception {
            for (int neighbor : neighbors) {
                String inQueue = queueName(neighbor, id);
                channel.queueDeclare(inQueue, false, false, false, null);

                DeliverCallback callback = (consumerTag, delivery) -> {
                    String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
                    System.out.println("[Node " + id + "] received from node " + neighbor + " on " + inQueue + " : " + msg);
                };

                channel.basicConsume(inQueue, true, callback, consumerTag -> {});
            }

            System.out.println("[Node " + id + "] started. Neighbors = " + neighbors);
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

        // Check symmetry, diagonal, and allowed values
        for (int i = 0; i < n; i++) {
            if (matrix[i][i] != 0) {
                throw new IllegalArgumentException("Diagonal must be 0 (no self-loops).");
            }
            for (int j = 0; j < n; j++) {
                if (matrix[i][j] != 0 && matrix[i][j] != 1) {
                    throw new IllegalArgumentException("Matrix entries must be 0 or 1.");
                }
                if (matrix[i][j] != matrix[j][i]) {
                    throw new IllegalArgumentException("Matrix must be symmetric for an undirected tree.");
                }
            }
        }

        // Count edges
        int edges = 0;
        for (int i = 0; i < n; i++) {
            for (int j = i + 1; j < n; j++) {
                if (matrix[i][j] == 1) edges++;
            }
        }

        if (edges != n - 1) {
            throw new IllegalArgumentException("Not a tree: number of edges must be n-1.");
        }

        // Check connectivity with BFS
        boolean[] visited = new boolean[n];
        Queue<Integer> q = new LinkedList<>();
        q.add(0);
        visited[0] = true;
        int visitedCount = 0;

        while (!q.isEmpty()) {
            int u = q.poll();
            visitedCount++;
            for (int v = 0; v < n; v++) {
                if (matrix[u][v] == 1 && !visited[v]) {
                    visited[v] = true;
                    q.add(v);
                }
            }
        }

        if (visitedCount != n) {
            throw new IllegalArgumentException("Not a tree: graph is not connected.");
        }
    }

    private static Map<Integer, List<Integer>> buildAdjacency(int[][] matrix) {
        int n = matrix.length;
        Map<Integer, List<Integer>> adj = new HashMap<>();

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

    private static void declareTreeQueues(Channel setupChannel, int[][] matrix) throws Exception {
        int n = matrix.length;

        for (int i = 0; i < n; i++) {
            for (int j = i + 1; j < n; j++) {
                if (matrix[i][j] == 1) {
                    String qij = queueName(i, j);
                    String qji = queueName(j, i);

                    setupChannel.queueDeclare(qij, false, false, false, null);
                    setupChannel.queueDeclare(qji, false, false, false, null);

                    System.out.println("Declared queues: " + qij + " and " + qji);
                }
            }
        }
    }

    private static void printTree(Map<Integer, List<Integer>> adj) {
        System.out.println("\nTree topology:");
        for (Map.Entry<Integer, List<Integer>> entry : adj.entrySet()) {
            System.out.println("Node " + entry.getKey() + " -> " + entry.getValue());
        }
        System.out.println();
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.out.println("Usage: java TreeWithRabbitMQ <matrix-file>");
            System.out.println("Example: java TreeWithRabbitMQ tree.txt");
            return;
        }

        String matrixFile = args[0];

        int[][] matrix = readMatrix(matrixFile);
        validateTree(matrix);
        Map<Integer, List<Integer>> adj = buildAdjacency(matrix);

        printTree(adj);

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setVirtualHost(VHOST);

        Connection connection = factory.newConnection();

        Channel setupChannel = connection.createChannel();
        declareTreeQueues(setupChannel, matrix);

        List<NodeRuntime> nodes = new ArrayList<>();
        for (int i = 0; i < matrix.length; i++) {
            NodeRuntime node = new NodeRuntime(i, adj.get(i), connection);
            node.start();
            nodes.add(node);
        }

        System.out.println("\nTree successfully instantiated with RabbitMQ.");
        System.out.println("Each undirected edge {i,j} is represented by two queues:");
        System.out.println("q_i_j and q_j_i");

        // Keep process alive
        Thread.currentThread().join();
    }
}