package pl.app.presence.user_status.application.domain.model;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class StatusManager {
    private static final Map<Status.Type, Status> STATUS_INSTANCES;

    static {
        Map<Status.Type, Status> instances = new HashMap<>();

        instances.put(
                Status.Type.ONLINE,
                new Status(Status.Type.ONLINE, "Online", Map.of("notification", true))
        );
        instances.put(
                Status.Type.IDLE,
                new Status(Status.Type.IDLE, "Idle", Map.of("notification", true))
        );
        instances.put(
                Status.Type.DO_NOT_DISTURB,
                new Status(Status.Type.DO_NOT_DISTURB, "Do not disturb", Map.of("notification", false))
        );
        instances.put(
                Status.Type.INVISIBLE,
                new Status(Status.Type.INVISIBLE, "Offline", Map.of("notification", false))
        );

        STATUS_INSTANCES = Collections.unmodifiableMap(instances);
    }

    private StatusManager() {

    }

    public static Status getInstance(Status.Type type) {
        return STATUS_INSTANCES.get(type);
    }

    public static Status getDefaultInstance() {
        return STATUS_INSTANCES.get(Status.Type.ONLINE);
    }

    public static Map<Status.Type, Status> getInstances() {
        return STATUS_INSTANCES;
    }
}