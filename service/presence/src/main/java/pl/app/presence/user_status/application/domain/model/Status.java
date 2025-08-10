package pl.app.presence.user_status.application.domain.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.util.Map;

@Getter
@NoArgsConstructor
@AllArgsConstructor
public class Status {
    private Type type;
    private String message;
    private Map<String, Object> metadata;

    @Getter
    public enum Type {
        ONLINE("ONLINE"),
        IDLE("IDLE"),
        DO_NOT_DISTURB("DO_NOT_DISTURB"),
        INVISIBLE("INVISIBLE");

        private final String name;

        Type(String name) {
            this.name = name;
        }
    }
}