package publish_subscribe;

import com.rabbitmq.client.BuiltinExchangeType;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;

public class ArticlePublisher {

	private final static String EXCHANGE_NAME = "journal";

	public static void main(String[] argv) throws Exception {
		ConnectionFactory factory = new ConnectionFactory();
		factory.setHost("localhost");
		
		try (Connection connection = factory.newConnection();
		     
				Channel channel = connection.createChannel()) {
			
				channel.exchangeDeclare(EXCHANGE_NAME, BuiltinExchangeType.FANOUT);
				
				
				String message = argv.length < 1 ? "Blank Article" :
                    String.join(" ", argv);
				

				channel.basicPublish(EXCHANGE_NAME, "", null, message.getBytes("UTF-8"));
				
				System.out.println(" [x] Sent the article : '" + message + "'");
		}
		
		
	}

}
