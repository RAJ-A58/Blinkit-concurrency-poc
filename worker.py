import pika 
import json
import time
import os
from dotenv import load_dotenv

load_dotenv()
processed_orders = set()  # Set to keep track of processed order IDs

def start_worker():
    print("[worker]Starting RabbitMQ worker (Consumer)")
    
    #connect to RabbitMQ using docker container hostname
    host=os.getenv("RABBITMQ_HOST", "localhost")
    connection=pika.BlockingConnection(pika.ConnectionParameters(host))
    channel=connection.channel()    
    
    channel.queue_declare(queue='telephony_queue')
    
    def callback(ch, method, properties, body):
        data=json.loads(body)
        order_id=data["order_id"]
        #default strategy is RabbitMQ Message Queue if not provided
        strategy=data.get("strategy", 'RabbitMQ Message Queue')
        print(f"[worker] Recieved Ticker for order:{order_id}")
        if order_id in  processed_orders:
            print(f"[worker] Order {order_id} has already been processed. Skipping.")
            #ack for acknowledgement of message to RabbitMQ to delete the message as that i have processed it.
        else:
            print(f"[worker] Processing order {order_id} with strategy: {strategy}")
            # Simulate processing time
            time.sleep(2)
            processed_orders.add(order_id)  # Mark the order as processed
            print(f"[worker] Finished processing order {order_id}")

        ch.basic_ack(delivery_tag=method.delivery_tag)              #ack for acknowledgement of message to RabbitMQ to delete the message as that i have processed it.
        
    channel.basic_consume(queue='telephony_queue', on_message_callback=callback)
    print('[worker] Waiting for messages. To exit press CTRL+C')
    channel.start_consuming()
    
if __name__ == "__main__":
    start_worker()