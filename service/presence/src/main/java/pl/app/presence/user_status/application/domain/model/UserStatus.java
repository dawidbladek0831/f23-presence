package pl.app.presence.user_status.application.domain.model;

import lombok.Getter;
import lombok.NoArgsConstructor;
import org.bson.types.ObjectId;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

@Document(collection = "user-status")
@Getter
@NoArgsConstructor
public class UserStatus {
    @Id
    private ObjectId id;
    @Indexed(name = "user_idx")
    private String userId;
    private Status.Type type;
    private String customMessage;

    public UserStatus(String userId, Status type, String customMessage) {
        this.id = ObjectId.get();
        this.userId = userId;
        this.type = type.getType();
        this.customMessage = customMessage;
    }

    public void setType(Status type) {
        this.type = type.getType();
    }

    public void setCustomMessage(String customMessage) {
        this.customMessage = customMessage;
    }
}