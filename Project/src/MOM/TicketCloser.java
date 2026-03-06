package MOM;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.Connection;
import com.rabbitmq.client.ConnectionFactory;
import com.rabbitmq.client.DeliverCallback;
import com.rabbitmq.client.MessageProperties;

public class TicketCloser {

		  private final static String TASK_QUEUE_NAME = "ticketing_queue";
		  
		  private static void ResolveTicket(String ticket) throws InterruptedException {
			    for (char ch: ticket.toCharArray()) {
			        if (ch == '.') {
			        	  try {
			                  Thread.sleep(1000);
			              } catch (InterruptedException _ignored) {
			                  Thread.currentThread().interrupt();
			              }
			        }
			    }
			}
		  

		  public static void main(String[] argv) throws Exception {
		    ConnectionFactory factory = new ConnectionFactory();
		    factory.setHost("localhost");
		    Connection connection = factory.newConnection();
		    Channel channel = connection.createChannel();

		    boolean durable = true;
		    channel.queueDeclare(TASK_QUEUE_NAME, durable, false, false, null);
		    System.out.println(" [*] Waiting for a ticket. To exit press CTRL+C");
		    
		    channel.basicQos(1); // accept only one unack-ed ticket at a time 
		    
		    DeliverCallback deliverCallback = (consumerTag, delivery) -> {
		    	  String ticket = new String(delivery.getBody(), "UTF-8");

		    	  System.out.println(" [x] Received a ticket with '" + ticket + "' tasks");
		    	  try {
		    		  ResolveTicket(ticket);
		    	  } catch (InterruptedException e) {
					// TODO Auto-generated catch block
					e.printStackTrace();
				} finally {
		    	    System.out.println(" [x] Ticket Closed");
		    	    channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
		    	  }
		    	};
		    	boolean autoAck = false; 
		    	channel.basicConsume(TASK_QUEUE_NAME, autoAck, deliverCallback, consumerTag -> { });
		  }
		  
}
