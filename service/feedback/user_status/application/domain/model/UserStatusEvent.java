package pl.app.presence.user_status.application.domain.model;

import org.bson.types.ObjectId;
import pl.app.common.event.Event;

public interface UserStatusEvent {
    record UserStatusChangedEvent(
            ObjectId id,
            String userId,
            Status.Type type,
            String customMessage
    ) implements Event {
    }
}
