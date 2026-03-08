import com.rabbitmq.client.*;

import java.nio.charset.StandardCharsets;

public class RingElectionNode {

    private static final String HOST = "seal.lmq.cloudamqp.com";
    private static final int PORT = 5672;
    private static final String USERNAME = "pivwqphw";
    private static final String PASSWORD = "PWd3oPyJh8GQC2awGmRYBPmqDZ_YrGeX";
    private static final String VHOST = "pivwqphw";

    private final int myId;
    private final String name;
    private final String inQueue;
    private final String outQueue;
    private final Channel channel;

    private boolean electionStarted = false;
    private boolean electedKnown = false;

    public RingElectionNode(int myId, String name, String inQueue, String outQueue, Channel channel) {
        this.myId = myId;
        this.name = name;
        this.inQueue = inQueue;
        this.outQueue = outQueue;
        this.channel = channel;
    }

    private void send(String msg) throws Exception {
        channel.basicPublish("", outQueue, null, msg.getBytes(StandardCharsets.UTF_8));
        System.out.println("[" + name + "] sent to " + outQueue + " : " + msg);
    }

    private void handleMessage(String msg) throws Exception {
        System.out.println("[" + name + "] received on " + inQueue + " : " + msg);

        String[] parts = msg.split(":");

        if (parts[0].equals("ELECTION")) {
            int candidateId = Integer.parseInt(parts[1]);
            int initiatorId = Integer.parseInt(parts[2]);

            // If the message comes back to the initiator, election is finished.
            if (initiatorId == myId && electionStarted) {
                System.out.println("[" + name + "] election completed, elected ID = " + candidateId);
                send("ELECTED:" + candidateId);
                electedKnown = true;
                return;
            }

            int forwardedId = Math.min(candidateId, myId);
            send("ELECTION:" + forwardedId + ":" + initiatorId);
            return;
        }

        if (parts[0].equals("ELECTED")) {
            int electedId = Integer.parseInt(parts[1]);
            System.out.println("[" + name + "] learned elected ID = " + electedId);

            // Forward once around the ring until it comes back to the elected node.
            if (!(electedId == myId && electedKnown)) {
                electedKnown = true;
                send(msg);
            } else {
                System.out.println("[" + name + "] elected announcement returned to elected node, stopping.");
            }
        }
    }

    public void startConsumer() throws Exception {
        channel.queueDeclare(inQueue, false, false, false, null);
        channel.queueDeclare(outQueue, false, false, false, null);

        System.out.println("[" + name + "] started with ID = " + myId);
        System.out.println("[" + name + "] in = " + inQueue + ", out = " + outQueue);

        DeliverCallback callback = (consumerTag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                handleMessage(msg);
            } catch (Exception e) {
                e.printStackTrace();
            }
        };

        channel.basicConsume(inQueue, true, callback, consumerTag -> {});
    }

    public void startElection() throws Exception {
        electionStarted = true;
        String msg = "ELECTION:" + myId + ":" + myId;
        send(msg);
        System.out.println("[" + name + "] initiated election with ID " + myId);
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4 || args.length > 5) {
            System.out.println("Usage: java RingElectionNode <id> <name> <inQueue> <outQueue> [start]");
            System.out.println("Example node 1: java RingElectionNode 5 N1 q31 q12 start");
            System.out.println("Example node 2: java RingElectionNode 8 N2 q12 q23");
            System.out.println("Example node 3: java RingElectionNode 2 N3 q23 q31");
            return;
        }

        int myId = Integer.parseInt(args[0]);
        String name = args[1];
        String inQueue = args[2];
        String outQueue = args[3];
        boolean start = args.length == 5 && args[4].equalsIgnoreCase("start");

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setVirtualHost(VHOST);

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        RingElectionNode node = new RingElectionNode(myId, name, inQueue, outQueue, channel);
        node.startConsumer();

        if (start) {
            Thread.sleep(1000);
            node.startElection();
        }
    }
}