package dev.raulh.workforcesync.contract;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Maps the {@link EventHeaders#EVENT_TYPE} header to and from contract classes. Derived from the
 * sealed hierarchy itself, so adding a permitted subtype registers it automatically.
 */
public final class EventTypes {

    private static final Map<String, Class<? extends WorkforceEvent>> BY_NAME =
            Arrays.stream(WorkforceEvent.class.getPermittedSubclasses())
                    .map(EventTypes::asEventClass)
                    .collect(Collectors.toUnmodifiableMap(Class::getSimpleName, Function.identity()));

    private EventTypes() {}

    public static String nameOf(WorkforceEvent event) {
        return event.getClass().getSimpleName();
    }

    public static Optional<Class<? extends WorkforceEvent>> classFor(String name) {
        return Optional.ofNullable(name).map(BY_NAME::get);
    }

    @SuppressWarnings("unchecked")
    private static Class<? extends WorkforceEvent> asEventClass(Class<?> type) {
        return (Class<? extends WorkforceEvent>) type;
    }
}
