package dev.raulh.workforcesync.source.punch;

import org.springframework.data.jpa.repository.JpaRepository;

public interface PunchRepository extends JpaRepository<Punch, String> {}
