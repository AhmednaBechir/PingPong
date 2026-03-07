package pingpong;

import com.rabbitmq.client.*;
import java.nio.charset.StandardCharsets;

public class PingPong {

    enum State { NOT_STARTED, STARTED, PING, PONG }

    private final int id;
    private State state = State.NOT_STARTED;

    private final String inQueue;
    private final String outQueue;
    private final Channel channel;

    public PingPong(int id, String inQueue, String outQueue, boolean autoStart) throws Exception {
        this.id = id;
        this.inQueue = inQueue;
        this.outQueue = outQueue;

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");
        Connection connection = factory.newConnection();
        channel = connection.createChannel();

        channel.queueDeclare(inQueue, false, false, false, null);
        channel.queueDeclare(outQueue, false, false, false, null);

        startConsumer();

        if (autoStart) {
            handleStart();
        }
    }

    private void handleStart() throws Exception {
        if (state == State.NOT_STARTED) {
            send("WANT_PING", id);
            state = State.STARTED;
        }
    }

    private void startConsumer() throws Exception {
        DeliverCallback callback = (tag, delivery) -> {
            String msg = new String(delivery.getBody(), StandardCharsets.UTF_8);
            try {
				handleMessage(msg);
			} catch (Exception e) {
				// TODO Auto-generated catch block
				e.printStackTrace();
			}
        };
        channel.basicConsume(inQueue, true, callback, tag -> {});
    }


    private void handleMessage(String msg) throws Exception {
        
        String[] parts = msg.split(":");
        String type = parts[0];
        int otherId = parts.length > 1 ? Integer.parseInt(parts[1]) : -1;

        switch (type) {
            case "WANT_PING":
                if (state == State.NOT_STARTED) {
                    send("GO_AHEAD");
                    state = State.PONG;
                } else if (state == State.STARTED) {
                    if (otherId < id) {
                        send("GO_AHEAD");
                        state = State.PONG;
                    } else {
                        send("PING");
                        state = State.PING;
                    }
                }
                break;

            case "PING":
                if (state == State.STARTED) {
                    send("PONG");
                    state = State.PONG;
                } else if (state == State.PONG) {
                    send("PONG");
                }
                break;

            case "PONG":
                if (state == State.PING) {
                    send("PING");
                }
                break;

            case "GO_AHEAD":
                if (state == State.STARTED) {
                    send("PING");
                    state = State.PING;
                } else if (state == State.PING) {
                 // here we do nothing, so we don't even need this whole else statement, the only reason we have it here, is to show we thought of this possibility   
                }
                break;
        }

    }

    private void send(String type) throws Exception {
        send(type, -1);
    }

    private void send(String type, int id) throws Exception {
        String msg;
        if (id == -1) {
            msg = type;
        } else {
            msg = type + ":" + id;
        }

        channel.basicPublish("", outQueue, null, msg.getBytes(StandardCharsets.UTF_8));
        System.out.println("Sent: " + msg + " | State=" + state);
    }



    public static void main(String[] args) throws Exception {

        int id = Integer.parseInt(args[0]);
        boolean start = Boolean.parseBoolean(args[1]);

        if (id == 1) {
            new PingPong(1, "queue1", "queue2", start);
        } else {
            new PingPong(2, "queue2", "queue1", start);
        }
    }
}