package io.kestra.plugin.kestra;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import lombok.extern.slf4j.Slf4j;

@Testcontainers
@Slf4j
public abstract class AbstractKestraEeContainerTest extends AbstractKestraContainerTest {
    @Container
    protected static final GenericContainer<?> KESTRA_EE_CONTAINER = new AbstractKestraEeContainerTest() {
    }.buildContainer("europe-west1-docker.pkg.dev/kestra-host/docker/kestra-ee:" + System.getProperty("kestraImageTag") + "-no-plugins", true);

    @Override
    protected GenericContainer<?> getContainer() {
        return KESTRA_EE_CONTAINER;
    }
}
