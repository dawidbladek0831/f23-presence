package pl.app.presence.real_time_publisher.application.domain.service;

import org.springframework.stereotype.Component;
import pl.app.presence.real_time_publisher.application.port.in.SubscriptionCommand;
import pl.app.presence.real_time_publisher.application.port.in.SubscriptionService;
import reactor.core.publisher.Mono;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
class SubscriptionRegistry implements SubscriptionService {
    // Key: <domainObjectType, domainObjectId>, Value: Set of userIds
    private final Map<String, Set<String>> subscriptionMap = new ConcurrentHashMap<>();

    @Override
    public Mono<Void> add(SubscriptionCommand.AddSubscriptionCommand command) {
        String key = command.domainObjectType() + ":" + command.domainObjectId();
        subscriptionMap.computeIfAbsent(key, k -> ConcurrentHashMap.newKeySet()).add(command.userId());
        return Mono.empty();
    }

    @Override
    public Mono<Void> remove(SubscriptionCommand.RemoveSubscriptionCommand command) {
        String key = command.domainObjectType() + ":" + command.domainObjectId();
        Set<String> users = subscriptionMap.get(key);
        if (users != null) {
            users.remove(command.userId());
            if (users.isEmpty()) {
                subscriptionMap.remove(key);
            }
        }
        return Mono.empty();
    }

    public Set<String> getSubscribedUsers(String domainObjectType, String domainObjectId) {
        return subscriptionMap.getOrDefault(domainObjectType + ":" + domainObjectId, Set.of());
    }
}