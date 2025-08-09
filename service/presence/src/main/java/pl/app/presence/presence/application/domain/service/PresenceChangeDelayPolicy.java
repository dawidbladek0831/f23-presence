package pl.app.presence.presence.application.domain.service;

import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;
import pl.app.presence.presence.application.domain.model.Presence;
import pl.app.presence.presence.application.domain.model.UserPresence;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Component
@RequiredArgsConstructor
class PresenceChangeDelayPolicy {
    private final PresenceChangedPolicy presenceChangedPolicy;

    private final Map<String, PendingChange> pendingChanges = new ConcurrentHashMap<>();

    public Mono<UserPresence> process(UserPresence domain, Presence newPresence) {
        String userId = domain.getUserId();

        PendingChange existing = pendingChanges.get(userId);
        if (existing != null && existing.targetPresence == newPresence) {
            return Mono.just(domain);
        }
        if (newPresence == Presence.ONLINE) {
            presenceChangedPolicy.process(domain, newPresence).subscribe();
            return Mono.just(domain);
        }
        cancelPendingChange(userId);

        if (newPresence == domain.getPresence()) {
            return Mono.just(domain);
        }

        Disposable scheduled = Mono.delay(Duration.ofSeconds(30))
                .flatMap(tick -> presenceChangedPolicy.process(domain, newPresence))
                .doFinally(sig -> pendingChanges.remove(userId))
                .subscribe();

        pendingChanges.put(userId, new PendingChange(newPresence, scheduled));

        return Mono.just(domain);
    }

    private void cancelPendingChange(String userId) {
        PendingChange previous = pendingChanges.remove(userId);
        if (previous != null && !previous.disposable.isDisposed()) {
            previous.disposable.dispose();
        }
    }

    private record PendingChange(
            Presence targetPresence,
            Disposable disposable
    ) {
    }
}
