package pl.app.presence.presence.application.domain.model;

import lombok.Getter;

@Getter
public enum Presence {
    ONLINE("ONLINE"),
    IDLE("IDLE"),
    OFFLINE("OFFLINE");

    private final String name;

    Presence(String name) {
        this.name = name;
    }

    public static Presence getDefault() {
        return ONLINE;
    }
}