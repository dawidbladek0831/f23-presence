package pl.app.presence.group_member.query.model;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.annotation.Version;
import org.springframework.data.mongodb.core.index.CompoundIndex;
import org.springframework.data.mongodb.core.mapping.Document;
import pl.app.presence.group_member.application.domain.model.GroupMemberEvent;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

@Document(collection = "read-model-member-groups")
@Data
@NoArgsConstructor
@CompoundIndex(name = "user_idx", def = "{'userId': 1}")
public class MemberGroupsReadModel {
    @Id
    private ObjectId id;
    private String userId;

    private List<Group> groups;

    @Version
    @JsonIgnore
    private Long version;

    public MemberGroupsReadModel(String userId) {
        this.id = ObjectId.get();
        this.userId = userId;
        this.groups = new ArrayList<>();
    }

    public void handle(GroupMemberEvent.GroupMemberAddedEvent event) {
        this.groups.add(new Group(event.domainObjectType(), event.domainObjectId()));
    }

    public void handle(GroupMemberEvent.GroupMemberRemovedEvent event) {
        this.groups.removeIf(e ->
                Objects.equals(e.getDomainObjectType(), event.domainObjectType())
                        && Objects.equals(e.getDomainObjectId(), event.domainObjectId())
        );
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Group {
        private String domainObjectType;
        private String domainObjectId;
    }
}
