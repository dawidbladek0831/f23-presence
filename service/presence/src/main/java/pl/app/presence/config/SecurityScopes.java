package pl.app.presence.config;

import lombok.Getter;

@Getter
public enum SecurityScopes {
    SCOPE("scope");

    private final String scopeName;

    SecurityScopes(String scopeName) {
        this.scopeName = scopeName;
    }
}
