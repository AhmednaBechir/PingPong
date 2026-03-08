import com.rabbitmq.client.*;

import java.nio.charset.StandardCharsets;

public class StartRequester {

    private static final String HOST = "seal.lmq.cloudamqp.com";
    private static final int PORT = 5672;
    private static final String USERNAME = "pivwqphw";
    private static final String PASSWORD = "PWd3oPyJh8GQC2awGmRYBPmqDZ_YrGeX";
    private static final String VHOST = "pivwqphw";

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            System.out.println("Usage: java StartRequester <reqQueue>");
            System.out.println("Example: java StartRequester reqA");
            return;
        }

        String reqQueue = args[0];

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost(HOST);
        factory.setPort(PORT);
        factory.setUsername(USERNAME);
        factory.setPassword(PASSWORD);
        factory.setVirtualHost(VHOST);

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            channel.queueDeclare(reqQueue, false, false, false, null);

            channel.basicPublish("", reqQueue, null, "START".getBytes(StandardCharsets.UTF_8));
            System.out.println("[Requester] sent START to " + reqQueue);
        }
    }
}
