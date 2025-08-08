package pl.app.presence.group_member.query.port;

import pl.app.presence.group_member.query.model.GroupMemberStatusReadModel;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface GroupMemberStatusReadModelQueryService {

    Mono<GroupMemberStatusReadModel> fetchBy(String userId, String domainObjectType, String domainObjectId);

    Flux<GroupMemberStatusReadModel> fetchAllBy(String userId);

    Flux<GroupMemberStatusReadModel> fetchAllBy(String domainObjectType, String domainObjectId);

    Flux<GroupMemberStatusReadModel> fetchAllBy(String userId, String domainObjectType, String domainObjectId, String cursor, Integer pageSize);
}
