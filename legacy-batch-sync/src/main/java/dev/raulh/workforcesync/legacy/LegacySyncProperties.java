package dev.raulh.workforcesync.legacy;

import java.nio.file.Path;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("legacy-sync")
public record LegacySyncProperties(@DefaultValue("build/extracts") Path outputDir) {}
