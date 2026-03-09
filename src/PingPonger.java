import com.rabbitmq.client.*;
import java.nio.charset.StandardCharsets;

public class PingPonger {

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
        System.out.println("[" + name + "] sent : " + msg);
    }

    private void handleReqMessage(String msg) throws Exception {
        if (msg.equals("START") && state == State.NOT_STARTED) {
            send("WANT_PING:" + myId);
            state = State.STARTED;
        }
    }

    private void handleInMessage(String msg) throws Exception {

        if (msg.startsWith("WANT_PING:")) {
            int receivedId = Integer.parseInt(msg.split(":")[1]);

            if (state == State.NOT_STARTED) {
                send("GO_AHEAD");
                state = State.PONG;
                return;
            }

            if (state == State.STARTED) {
                if (receivedId < myId) {
                    send("GO_AHEAD");
                    state = State.PONG;
                } else {
                    send("PING");
                    state = State.PING;
                }
                return;
            }
        }

        if (msg.equals("PING") && state == State.STARTED) {
            send("PONG");
            state = State.PONG;
            return;
        }

        if (msg.equals("GO_AHEAD") && state == State.PING) {
            return;
        }

        if (msg.equals("PONG") && state == State.PING) {
            send("PING");
            return;
        }

        if (msg.equals("PING") && state == State.PONG) {
            send("PONG");
            return;
        }

        if (msg.equals("GO_AHEAD") && state == State.STARTED) {
            send("PING");
            state = State.PING;
        }
    }

    public void start() throws Exception {

        channel.queueDeclare(reqQueue, false, false, false, null);
        channel.queueDeclare(inQueue, false, false, false, null);
        channel.queueDeclare(outQueue, false, false, false, null);

        DeliverCallback reqCallback = (tag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                handleReqMessage(msg);
            } catch (Exception e) {
                e.printStackTrace();
            }
        };

        DeliverCallback inCallback = (tag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
                handleInMessage(msg);
            } catch (Exception e) {
                e.printStackTrace();
            }
        };

        channel.basicConsume(reqQueue, true, reqCallback, tag -> {});
        channel.basicConsume(inQueue, true, inCallback, tag -> {});
    }

    public static void main(String[] args) throws Exception {

        int myId = Integer.parseInt(args[0]);
        String name = args[1];
        String reqQueue = args[2];
        String inQueue = args[3];
        String outQueue = args[4];

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        Connection connection = factory.newConnection();
        Channel channel = connection.createChannel();

        PingPonger node = new PingPonger(myId, name, channel, reqQueue, inQueue, outQueue);
        node.start();
    }
}