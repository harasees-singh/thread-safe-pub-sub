package cred.club.pubsubsystem.subscriber;

import cred.club.pubsubsystem.entities.Message;

public interface Subscriber {
    void onMessage(Message message);
    String getId();
}
