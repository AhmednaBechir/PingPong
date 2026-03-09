import com.rabbitmq.client.*;
import java.nio.charset.StandardCharsets;

public class StartRequester {

    public static void main(String[] args) throws Exception {

        String reqQueue = args[0];

        ConnectionFactory factory = new ConnectionFactory();
        factory.setHost("localhost");

        try (Connection connection = factory.newConnection();
             Channel channel = connection.createChannel()) {

            channel.queueDeclare(reqQueue, false, false, false, null);

            channel.basicPublish("", reqQueue, null, "START".getBytes(StandardCharsets.UTF_8));

            System.out.println("START sent to " + reqQueue);
        }
    }
}