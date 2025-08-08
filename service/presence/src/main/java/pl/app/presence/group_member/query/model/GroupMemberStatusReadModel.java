package pl.app.presence.group_member.query.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;
import pl.app.presence.user_status.application.domain.model.StatusManager;

import java.time.Instant;
import java.util.Objects;

@Document(collection = "read-model-group-member-status")
@Getter
@NoArgsConstructor
@CompoundIndex(name = "user_idx", def = "{'userId': 1}")
@CompoundIndex(name = "domain-object_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1}")
@CompoundIndex(name = "domain-object_user_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1, 'userId': 1}")
public class GroupMemberStatusReadModel {
    @Id
    private ObjectId id;
    private String domainObjectType;
    private String domainObjectId;
    private String userId;

    private Presence presence;
    private Instant lastSeen;
    private Status status;
    private String customMessage;

    public GroupMemberStatusReadModel(String domainObjectType, String domainObjectId, String userId) {
        this.id = ObjectId.get();
        this.domainObjectType = domainObjectType;
        this.domainObjectId = domainObjectId;
        this.userId = userId;
    }

    public GroupMemberStatusReadModel(ObjectId id, String domainObjectType, String domainObjectId, String userId) {
        this.id = id;
        this.domainObjectType = domainObjectType;
        this.domainObjectId = domainObjectId;
        this.userId = userId;

        this.presence = Presence.getDefault();
        this.lastSeen = Instant.now();
        this.status = StatusManager.getDefaultInstance();
        this.customMessage = "";
    }

    public GroupMemberStatusReadModel(ObjectId id, String domainObjectType, String domainObjectId, String userId, Presence presence, Instant lastSeen, Status status, String customMessage) {
        this.id = id;
        this.domainObjectType = domainObjectType;
        this.domainObjectId = domainObjectId;
        this.userId = userId;

        this.presence = presence;
        this.lastSeen = lastSeen;
        this.status = status;
        this.customMessage = customMessage;
    }

    public void handle(GroupMemberEvent.GroupMemberStatusChangedEvent event) {
        if (Objects.nonNull(event.presence())) {
            this.presence = event.presence();
        }
        if (Objects.nonNull(event.lastSeen())) {
            this.lastSeen = event.lastSeen();
        }
        if (Objects.nonNull(event.status())) {
            this.status = event.status();
        }
        if (Objects.nonNull(event.customMessage())) {
            this.customMessage = event.customMessage();
        }
    }
}
