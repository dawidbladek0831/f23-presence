package pl.app.presence.group_member.query.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.user_status.application.domain.model.Status;

import java.time.Instant;

@Document(collection = "group-member")
@Getter
@NoArgsConstructor
@CompoundIndex(name = "domain-object_user_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1, 'userId': 1}")
public class GroupMemberStatus {
    @Id
    private ObjectId id;
    private String domainObjectType;
    private String domainObjectId;
    private String userId;

    private Presence presence;
    private Instant lastSeen;
    private Status status;
    private String customMessage;
}
