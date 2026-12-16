package com.earhickenbick.notifications.api.repo;

import com.earhickenbick.notifications.api.domain.PublishIdempotencyEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

public interface PublishIdempotencyRepository extends JpaRepository<PublishIdempotencyEntity, Long> {
    Optional<PublishIdempotencyEntity> findByIdemKey(String idemKey);
}
