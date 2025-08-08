package pl.app.presence.real_time_publisher.application.port.in;

import reactor.core.publisher.Mono;

public interface SubscriptionService {
    Mono<Void> add(SubscriptionCommand.AddSubscriptionCommand command);

    Mono<Void> remove(SubscriptionCommand.RemoveSubscriptionCommand command);
}