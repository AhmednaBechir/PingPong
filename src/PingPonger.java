import com.rabbitmq.client.*;

import java.nio.charset.StandardCharsets;

public class PingPonger {

    private static final String HOST = "seal.lmq.cloudamqp.com";
    private static final int PORT = 5672;
    private static final String USERNAME = "pivwqphw";
    private static final String PASSWORD = "PWd3oPyJh8GQC2awGmRYBPmqDZ_YrGeX";
    private static final String VHOST = "pivwqphw";

    enum State {
        NOT_STARTED,
        STARTED,
        PING,
        PONG
    }

    private final int myId;
    private final String name;
    private State state;

    private final Channel channel;
    private final String reqQueue;
    private final String inQueue;
    private final String outQueue;

    public PingPonger(int myId, String name, Channel channel,
                      String reqQueue, String inQueue, String outQueue) {
        this.myId = myId;
        this.name = name;
        this.channel = channel;
        this.reqQueue = reqQueue;
        this.inQueue = inQueue;
        this.outQueue = outQueue;
        this.state = State.NOT_STARTED;
    }

    private void send(String msg) throws Exception {
        channel.basicPublish("", outQueue, null, msg.getBytes(StandardCharsets.UTF_8));
        System.out.println("[" + name + "] sent to " + outQueue + " : " + msg);
    }

    private void handleReqMessage(String msg) throws Exception {
        System.out.println("[" + name + "] req ? " + msg + "   | current state = " + state);

        // rule 1:
        // req ? START && state == NOT_STARTED -> out ! <WANT_PING, ID>; state = STARTED
        if (msg.equals("START") && state == State.NOT_STARTED) {
            send("WANT_PING:" + myId);
            state = State.STARTED;
            System.out.println("[" + name + "] rule 1 applied -> state = STARTED");
        }
    }

    private void handleInMessage(String msg) throws Exception {
        System.out.println("[" + name + "] in ? " + msg + "   | current state = " + state);

        if (msg.startsWith("WANT_PING:")) {
            int receivedId = Integer.parseInt(msg.split(":")[1]);

            // rule 2:
            // in ? <WANT_PING, ID> && state == NOT_STARTED -> out ! GO_AHEAD; state = PONG
            if (state == State.NOT_STARTED) {
                send("GO_AHEAD");
                state = State.PONG;
                System.out.println("[" + name + "] rule 2 applied -> state = PONG");
                return;
            }

            // rule 3:
            // in ? <WANT_PING, ID> && state == STARTED ->
            // IF ID < id
            //    out ! GO_AHEAD; state = PONG
            // ELSE
            //    out ! PING; state = PING
            if (state == State.STARTED) {
                if (receivedId < myId) {
                    send("GO_AHEAD");
                    state = State.PONG;
                    System.out.println("[" + name + "] rule 3 (receivedId < myId) applied -> state = PONG");
                } else {
                    send("PING");
                    state = State.PING;
                    System.out.println("[" + name + "] rule 3 (receivedId >= myId) applied -> state = PING");
                }
                return;
            }
        }

        // rule 4:
        // in ? PING && state == STARTED -> out ! PONG; state = PONG
        if (msg.equals("PING") && state == State.STARTED) {
            send("PONG");
            state = State.PONG;
            System.out.println("[" + name + "] rule 4 applied -> state = PONG");
            return;
        }

        // rule 5:
        // in ? GO_AHEAD && state == PING -> do nothing
        if (msg.equals("GO_AHEAD") && state == State.PING) {
            System.out.println("[" + name + "] rule 5 applied -> do nothing");
            return;
        }

        // rule 6:
        // in ? PONG && state == PING -> out ! PING
        if (msg.equals("PONG") && state == State.PING) {
            send("PING");
            System.out.println("[" + name + "] rule 6 applied -> state stays PING");
            return;
        }

        // rule 7:
        // in ? PING && state == PONG -> out ! PONG
        if (msg.equals("PING") && state == State.PONG) {
            send("PONG");
            System.out.println("[" + name + "] rule 7 applied -> state stays PONG");
            return;
        }

        // rule 8:
        // in ? GO_AHEAD && state == STARTED -> out ! PING; state = PING
        if (msg.equals("GO_AHEAD") && state == State.STARTED) {
            send("PING");
            state = State.PING;
            System.out.println("[" + name + "] rule 8 applied -> state = PING");
            return;
        }

        System.out.println("[" + name + "] no rule matched");
    }

    public void start() throws Exception {
        channel.queueDeclare(reqQueue, false, false, false, null);
        channel.queueDeclare(inQueue, false, false, false, null);
        channel.queueDeclare(outQueue, false, false, false, null);

        System.out.println("[" + name + "] started with ID = " + myId);
        System.out.println("[" + name + "] req=" + reqQueue + " in=" + inQueue + " out=" + outQueue);
        System.out.println("[" + name + "] initial state = " + state);

        DeliverCallback reqCallback = (consumerTag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                handleReqMessage(msg);
            } catch (Exception e) {
                e.printStackTrace();
            }
        };

        DeliverCallback inCallback = (consumerTag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                handleInMessage(msg);
            } catch (Exception e) {
                e.printStackTrace();
            }
        };

        channel.basicConsume(reqQueue, true, reqCallback, consumerTag -> {});
        channel.basicConsume(inQueue, true, inCallback, consumerTag -> {});
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            System.out.println("Usage: java PingPonger <id> <name> <reqQueue> <inQueue> <outQueue>");
            System.out.println("Example A: java PingPonger 1 A reqA qBA qAB");
            System.out.println("Example B: java PingPonger 2 B reqB qAB qBA");
            return;
        }

        int myId = Integer.parseInt(args[0]);
        String name = args[1];
        String reqQueue = args[2];
        String inQueue = args[3];
        String outQueue = args[4];

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setVirtualHost(VHOST);

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        PingPonger node = new PingPonger(myId, name, channel, reqQueue, inQueue, outQueue);
        node.start();
    }
}