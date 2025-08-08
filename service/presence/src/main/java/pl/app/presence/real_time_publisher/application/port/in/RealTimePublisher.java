package pl.app.presence.real_time_publisher.application.port.in;

import reactor.core.publisher.Mono;

public interface RealTimePublisher {
    Mono<Void> publish(String domainObjectType, String domainObjectId, Object Event);
}