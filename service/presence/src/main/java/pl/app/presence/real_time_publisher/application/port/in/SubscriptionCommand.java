package pl.app.presence.real_time_publisher.application.port.in;

public interface SubscriptionCommand {

    record AddSubscriptionCommand(
            String domainObjectType,
            String domainObjectId,
            String userId
    ) {
    }

    record RemoveSubscriptionCommand(
            String domainObjectType,
            String domainObjectId,
            String userId
    ) {
    }
}