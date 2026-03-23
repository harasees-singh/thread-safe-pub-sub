package cred.club.pubsubsystem;

import cred.club.pubsubsystem.entities.Message;
import cred.club.pubsubsystem.entities.Topic;
import cred.club.pubsubsystem.subscriber.Subscriber;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public class PubSubService {
    private static final PubSubService INSTANCE = new PubSubService();
    private final ExecutorService deliveryExecutor;
    private final Map<String, Topic> topicRegistry;

    private PubSubService() {
        this.topicRegistry = new ConcurrentHashMap<>();
        this.deliveryExecutor = Executors.newCachedThreadPool();
    }

    public static PubSubService getInstance() {
        return INSTANCE;
    }

    public void createTopic(String topicName) {
        // atomic
        topicRegistry.putIfAbsent(topicName, new Topic(topicName, deliveryExecutor));
        System.out.println("Topic " + topicName + " has been created.");
    }

    public void subscribe(String topicName, Subscriber subscriber) {
        Topic topic = topicRegistry.get(topicName);
        if (topic == null) {
            throw new IllegalStateException("Topic " + topicName + " not found.");
        }

        // atomic
        topic.addSubscriber(subscriber);
        System.out.println("Topic " + topicName + " has been subscribed.");
    }

    public void unsubscribe(String topicName, Subscriber subscriber) {
        Topic topic = topicRegistry.get(topicName);
        if (topic == null) {
            throw new IllegalStateException("Topic " + topicName + " not found.");
        }

        topic.removeSubscriber(subscriber);
        System.out.println("Topic " + topicName + " has been unsubscribed.");
    }

    public void publish(String topicName, Message message) {
        System.out.println("publishing message to topic " + topicName + ": " + message);
        Topic topic = topicRegistry.get(topicName);
        if (topic == null) {
            throw new IllegalStateException("Topic " + topicName + " not found.");
        }
        topic.broadcast(message);
    }

    public void shutdown() {
        System.out.println("PubSubService shutting down...");
        deliveryExecutor.shutdown();
        try {
            // Wait a reasonable time for existing tasks to complete
            if (!deliveryExecutor.awaitTermination(60, TimeUnit.SECONDS)) {
                deliveryExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            deliveryExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        System.out.println("PubSubService has been shut down.");
    }
}
