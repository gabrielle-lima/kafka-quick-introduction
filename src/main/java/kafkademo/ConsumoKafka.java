package kafkademo;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;


	public class ConsumoKafka {

	    public static void main(String[] args) {
	        Properties props = new Properties();
	        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
	        props.put(ConsumerConfig.GROUP_ID_CONFIG, "consumer-group1");
	        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
	        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
	        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"); // IMPORTANT

	        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
	        consumer.subscribe(Collections.singletonList("testejava"));

	        while (true) {
	            ConsumerRecords<String, String> records =
	                consumer.poll(Duration.ofMillis(100));

	            records.forEach(record -> {
	                System.out.println("Received: " + record.value());
	            });
	        }
	    }
	}
	

