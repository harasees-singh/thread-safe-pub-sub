package cred.club.pubsubsystem.entities;

import cred.club.pubsubsystem.subscriber.Subscriber;
import lombok.Getter;

import java.util.Set;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.concurrent.ExecutorService;

public class Topic {
    @Getter
    private final String name;
    private final Set<Subscriber> subscribers;
    private final ExecutorService deliveryExecutor;

    public Topic(String name, ExecutorService deliveryExecutor) {
        this.name = name;
        this.subscribers = new CopyOnWriteArraySet<>();
        this.deliveryExecutor = deliveryExecutor;
    }

    public void addSubscriber(Subscriber subscriber) {
        this.subscribers.add(subscriber);
    }

    public void removeSubscriber(Subscriber subscriber) {
        this.subscribers.remove(subscriber);
    }

    public void broadcast(Message message) {
        for (Subscriber subscriber : subscribers) {
            deliveryExecutor.submit(() -> {
                try  {
                    subscriber.onMessage(message);
                } catch (Exception e) {
                    System.err.println(e.getMessage());
                }
            });
        }
    }
}
