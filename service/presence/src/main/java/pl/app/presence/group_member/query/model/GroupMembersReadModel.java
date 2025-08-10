package pl.app.presence.group_member.query.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Version;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;

import java.util.HashSet;
import java.util.Set;

@Document(collection = "read-model-group-members")
@Data
@NoArgsConstructor
@CompoundIndex(name = "domain-object_idx", def = "{'domainObjectType': 1, 'domainObjectId': 1}")
public class GroupMembersReadModel {
    @Id
    private ObjectId id;
    private String domainObjectType;
    private String domainObjectId;
    private Set<String> members;

    @Version
    @JsonIgnore
    private Long version;

    public GroupMembersReadModel(String domainObjectType, String domainObjectId) {
        this.id = ObjectId.get();
        this.domainObjectType = domainObjectType;
        this.domainObjectId = domainObjectId;
        this.members = new HashSet<>();
    }

    public void handle(GroupMemberEvent.GroupMemberAddedEvent event) {
        this.members.add(event.userId());
    }

    public void handle(GroupMemberEvent.GroupMemberRemovedEvent event) {
        this.members.remove(event.userId());
    }
}
