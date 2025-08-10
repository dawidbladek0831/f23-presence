package pl.app.presence.presence.application.domain.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;

@Document(collection = "user-presence")
@Getter
@NoArgsConstructor
public class UserPresence {
    @Id
    private ObjectId id;
    @Indexed(name = "user_idx")
    private String userId;
    private Presence presence;
    private Instant lastSeen;

    public UserPresence(String userId, Presence presence, Instant lastSeen) {
        this.id = ObjectId.get();
        this.userId = userId;
        this.presence = presence;
        this.lastSeen = lastSeen;
    }

    public void updateLastSeen() {
        this.lastSeen = Instant.now();
    }

    public void changePresence(Presence newPresence) {
        this.presence = newPresence;
        this.updateLastSeen();
    }
}