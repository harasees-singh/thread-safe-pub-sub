package cred.club.pubsubsystem.subscriber;

import cred.club.pubsubsystem.entities.Message;

public class AlertSubscriber implements Subscriber {
    private final String id;
    public AlertSubscriber(String id) {
        this.id = id;
    }

    @Override
    public void onMessage(Message message) {
        System.out.printf("!!! [ALERT - %s] : '%s' !!!%n", id, message.getPayload());
    }

    @Override
    public String getId() {
        return this.id;
    }
}
