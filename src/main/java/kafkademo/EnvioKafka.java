package kafkademo;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class EnvioKafka {

	public static void main(String[] args) throws InterruptedException, ExecutionException {
		Properties properties = new Properties();
		properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
		properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
		properties.put(ProducerConfig.ACKS_CONFIG, "all");

		

		KafkaProducer<String, String> kafkaProducer = new KafkaProducer<>(properties);
		ProducerRecord<String, String> record = new ProducerRecord<String, String>("testejava", "Olá mundo");
		kafkaProducer.send(record, (metadata, exception) -> {
		    if (exception != null) {
		        exception.printStackTrace();
		    } else {
		        System.out.println("Sent to topic: " + metadata.topic());
		        System.out.println("Partition: " + metadata.partition());
		        System.out.println("Offset: " + metadata.offset());
		    }
		}).get();
		
	}

}
