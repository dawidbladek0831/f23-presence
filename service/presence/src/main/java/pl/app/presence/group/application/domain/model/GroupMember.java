package pl.app.presence.group.application.domain.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;

import java.time.Instant;
import java.util.Objects;

@Document(collection = "group-member")
@Getter
@NoArgsConstructor
@CompoundIndex(name = "domain-object_user_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1, 'userId': 1}")
public class GroupMember {
    @Id
    private ObjectId id;
    private String domainObjectType;
    private String domainObjectId;
    private String userId;

    private Presence presence;
    private Instant lastSeen;
    private Status status;
    private String customMessage;

    public GroupMember(String domainObjectType, String domainObjectId, String userId) {
        this.id = ObjectId.get();
        this.domainObjectType = domainObjectType;
        this.domainObjectId = domainObjectId;
        this.userId = userId;
    }

    public void setStatus(Presence presence, Instant lastSeen, Status status, String customMessage) {
        if (Objects.nonNull(presence)) {
            this.presence = presence;
        }
        if (Objects.nonNull(lastSeen)) {
            this.lastSeen = lastSeen;
        }
        if (Objects.nonNull(status)) {
            this.status = status;
        }
        if (Objects.nonNull(customMessage)) {
            this.customMessage = customMessage;
        }
    }
}
