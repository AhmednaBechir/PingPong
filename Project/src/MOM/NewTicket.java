package MOM;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.MessageProperties;

public class NewTicket {

	private final static String QUEUE_NAME = "ticketing_queue";

	public static void main(String[] argv) throws Exception {
		ConnectionFactory factory = new ConnectionFactory();
		factory.setHost("localhost");
		
		try (Connection connection = factory.newConnection();
		     
				Channel channel = connection.createChannel()) {
				
				boolean durable = true;
				channel.queueDeclare(QUEUE_NAME, durable, false, false, null);

				String ticket = argv.length < 1 ? "." :
                    String.join(" ", argv);

				
				channel.basicPublish("", QUEUE_NAME, 
						MessageProperties.PERSISTENT_TEXT_PLAIN, 
						ticket.getBytes("UTF-8"));
				
				System.out.println(" [x] Submitted a ticket with '" + ticket + "' tasks");
		}
		
		
	}
	
}
