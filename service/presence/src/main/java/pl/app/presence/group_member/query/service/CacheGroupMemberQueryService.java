package pl.app.presence.group_member.query.service;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Primary;
import org.springframework.stereotype.Service;
import pl.app.presence.group_member.application.domain.model.GroupMember;
import pl.app.presence.group_member.query.port.GroupMemberQueryService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;

@Service
@Primary
class CacheGroupMemberQueryService implements GroupMemberQueryService {
    private final GroupMemberQueryService delegate;

    private final ConcurrentHashMap<String, Mono<GroupMember>> monoCache = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Flux<GroupMember>> fluxCache = new ConcurrentHashMap<>();

    public CacheGroupMemberQueryService(@Qualifier("groupMemberQueryServiceImpl") GroupMemberQueryService delegate) {
        this.delegate = delegate;
    }

    @Override
    public Mono<GroupMember> fetchBy(String userId, String domainObjectType, String domainObjectId) {
        String key = String.join(":", userId, domainObjectType, domainObjectId);
        return monoCache.computeIfAbsent(key, k ->
                delegate.fetchBy(userId, domainObjectType, domainObjectId)
                        .cache(Duration.ofMinutes(5))
        );
    }

    @Override
    public Flux<GroupMember> fetchAllBy(String userId) {
        String key = "allByUser:" + userId;
        return fluxCache.computeIfAbsent(key, k ->
                delegate.fetchAllBy(userId)
                        .cache(Duration.ofMinutes(5))
        );
    }

    @Override
    public Flux<GroupMember> fetchAllBy(String domainObjectType, String domainObjectId) {
        String key = "allByTypeId:" + domainObjectType + ":" + domainObjectId;
        return fluxCache.computeIfAbsent(key, k ->
                delegate.fetchAllBy(domainObjectType, domainObjectId)
                        .cache(Duration.ofMinutes(5))
        );
    }

    @Override
    public Flux<GroupMember> fetchAllBy(String userId, String domainObjectType, String domainObjectId, String cursor, Integer pageSize) {
        return delegate.fetchAllBy(userId, domainObjectType, domainObjectId, cursor, pageSize);
    }
}
