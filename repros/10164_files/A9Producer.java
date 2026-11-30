import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.List;
import java.util.Properties;

// Produces upserts for a fixed key set: keys k0..k(K-1), each record {"k","v","ts"}; runs for the given seconds.
public class A9Producer
{
    public static void main(String[] args)
            throws Exception
    {
        String topic = args[0];
        int keys = Integer.parseInt(args[1]);
        int ratePerSecond = Integer.parseInt(args[2]);
        int seconds = Integer.parseInt(args[3]);
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:19092");
        try (AdminClient admin = AdminClient.create(props)) {
            if (!admin.listTopics().names().get().contains(topic)) {
                admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get();
            }
        }
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("linger.ms", "5");
        long seq = 0;
        long end = System.currentTimeMillis() + seconds * 1000L;
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            while (System.currentTimeMillis() < end) {
                long tickStart = System.currentTimeMillis();
                for (int i = 0; i < ratePerSecond / 10; i++) {
                    String k = "k" + (seq % keys);
                    producer.send(new ProducerRecord<>(topic, k, "{\"k\":\"" + k + "\",\"v\":" + seq + ",\"ts\":" + System.currentTimeMillis() + "}"));
                    seq++;
                }
                long sleep = 100 - (System.currentTimeMillis() - tickStart);
                if (sleep > 0) {
                    Thread.sleep(sleep);
                }
            }
        }
        System.out.println("produced " + seq);
    }
}
