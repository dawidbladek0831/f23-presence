package pl.app.presence.group_member.application.domain.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "group-member")
@Getter
@NoArgsConstructor
@CompoundIndex(name = "user_idx", def = "{'userId': 1}")
@CompoundIndex(name = "domain-object_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1}")
@CompoundIndex(name = "domain-object_user_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1, 'userId': 1}")
public class GroupMember {
    @Id
    private ObjectId id;
    private String domainObjectType;
    private String domainObjectId;
    private String userId;

    public GroupMember(String domainObjectType, String domainObjectId, String userId) {
        this.id = ObjectId.get();
        this.domainObjectType = domainObjectType;
        this.domainObjectId = domainObjectId;
        this.userId = userId;
    }

}
