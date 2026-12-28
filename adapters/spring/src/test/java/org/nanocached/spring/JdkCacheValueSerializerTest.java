package org.nanocached.spring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InvalidClassException;
import java.io.ObjectInputFilter;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;
import org.junit.jupiter.api.Test;

/**
 * Proves {@link JdkCacheValueSerializer#deserialize} actually applies an {@link ObjectInputFilter}
 * (issue #232's trust-boundary fix), using the constructor overload rather than {@link
 * ObjectInputFilter.Config#setSerialFilter} — that JVM-wide setter can only succeed once per
 * process, so mutating it here would be order-dependent and could break any other test in the same
 * JVM that deserializes afterward.
 */
class JdkCacheValueSerializerTest {

    record User(String name, int age) implements Serializable {}

    public interface Named {
        String name();
    }

    interface Hidden {
        String name();
    }

    static final class FixedName implements InvocationHandler, Serializable {
        private static final long serialVersionUID = 1L;

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            return "fixed";
        }
    }

    static final class WritesAProxyItNeverReads implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String kept;
        private final transient Object neverReadBack;

        WritesAProxyItNeverReads(String kept, Object neverReadBack) {
            this.kept = kept;
            this.neverReadBack = neverReadBack;
        }

        private void writeObject(ObjectOutputStream out) throws IOException {
            out.defaultWriteObject();
            out.writeObject(neverReadBack);
        }
    }

    private static Object proxyOf(Class<?>... interfaces) {
        return Proxy.newProxyInstance(JdkCacheValueSerializerTest.class.getClassLoader(), interfaces, new FixedName());
    }

    private static URLClassLoader childOfTheTestLoader() {
        return new URLClassLoader(new URL[0], JdkCacheValueSerializerTest.class.getClassLoader());
    }

    @Test
    void aProxyOfANonPublicInterfaceInAParentOfTheGivenLoaderIsReadBack() throws IOException {
        try (URLClassLoader child = childOfTheTestLoader()) {
            JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(child);

            Object readBack = serializer.deserialize(serializer.serialize(proxyOf(Hidden.class, Named.class)));

            assertEquals("fixed", assertInstanceOf(Hidden.class, readBack).name());
            assertEquals("fixed", assertInstanceOf(Named.class, readBack).name());
        }
    }

    @Test
    void aFilterRejectingANonPublicInterfaceInAParentOfTheGivenLoaderBlocksItsProxy() throws IOException {
        ObjectInputFilter rejectHidden = filterInfo -> filterInfo.serialClass() == Hidden.class
                ? ObjectInputFilter.Status.REJECTED
                : ObjectInputFilter.Status.UNDECIDED;
        try (URLClassLoader child = childOfTheTestLoader()) {
            JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(rejectHidden, child);
            byte[] bytes = serializer.serialize(proxyOf(Hidden.class, Named.class));

            IllegalStateException thrown =
                    assertThrows(IllegalStateException.class, () -> serializer.deserialize(bytes));
            assertInstanceOf(InvalidClassException.class, thrown.getCause());
        }
    }

    @Test
    void aValueThatDiscardsAProxyOfANonPublicInterfaceInAParentOfTheGivenLoaderIsReadBack() throws IOException {
        try (URLClassLoader child = childOfTheTestLoader()) {
            JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(child);
            byte[] bytes =
                    serializer.serialize(new WritesAProxyItNeverReads("kept", proxyOf(Hidden.class, Named.class)));

            Object readBack = serializer.deserialize(bytes);

            assertEquals("kept", assertInstanceOf(WritesAProxyItNeverReads.class, readBack).kept);
        }
    }

    @Test
    void aFilterRejectingANonPublicInterfaceBlocksAValueThatDiscardsItsProxy() throws IOException {
        ObjectInputFilter rejectHidden = filterInfo -> filterInfo.serialClass() == Hidden.class
                ? ObjectInputFilter.Status.REJECTED
                : ObjectInputFilter.Status.UNDECIDED;
        try (URLClassLoader child = childOfTheTestLoader()) {
            JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(rejectHidden, child);
            byte[] bytes =
                    serializer.serialize(new WritesAProxyItNeverReads("kept", proxyOf(Hidden.class, Named.class)));

            IllegalStateException thrown =
                    assertThrows(IllegalStateException.class, () -> serializer.deserialize(bytes));
            assertInstanceOf(InvalidClassException.class, thrown.getCause());
        }
    }

    @Test
    void aProxyOfPublicInterfacesIsStillDefinedInTheGivenLoader() throws IOException {
        try (URLClassLoader child = childOfTheTestLoader()) {
            JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(child);

            Object readBack = serializer.deserialize(serializer.serialize(proxyOf(Named.class)));

            assertSame(child, readBack.getClass().getClassLoader());
            assertEquals("fixed", assertInstanceOf(Named.class, readBack).name());
        }
    }

    @Test
    void aProxyOfANonPublicInterfaceTheGivenLoaderCannotSeeStillFails() throws IOException {
        ClassLoader platformOnly = ClassLoader.getPlatformClassLoader();
        JdkCacheValueSerializer writer = new JdkCacheValueSerializer();
        byte[] bytes = writer.serialize(proxyOf(Hidden.class, Named.class));
        JdkCacheValueSerializer reader = new JdkCacheValueSerializer(platformOnly);

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> reader.deserialize(bytes));
        assertInstanceOf(ClassNotFoundException.class, thrown.getCause());
    }

    @Test
    void defaultConstructorRoundTripsNormally() {
        // The JVM under test starts with no -Djdk.serialFilter, so
        // ObjectInputFilter.Config.getSerialFilter() is null and the
        // no-arg constructor behaves exactly like unfiltered JDK
        // serialization.
        JdkCacheValueSerializer serializer = new JdkCacheValueSerializer();

        byte[] bytes = serializer.serialize(new User("Alice", 30));

        assertEquals(new User("Alice", 30), serializer.deserialize(bytes));
    }

    @Test
    void explicitFilterThatRejectsEverythingBlocksDeserialization() {
        ObjectInputFilter rejectAll = filterInfo -> ObjectInputFilter.Status.REJECTED;
        JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(rejectAll);

        byte[] bytes = serializer.serialize(new User("Alice", 30));

        IllegalStateException thrown = assertThrows(IllegalStateException.class, () -> serializer.deserialize(bytes));
        assertInstanceOf(InvalidClassException.class, thrown.getCause());
    }

    @Test
    void explicitFilterThatAllowsEverythingStillRoundTrips() {
        ObjectInputFilter allowAll = filterInfo -> ObjectInputFilter.Status.ALLOWED;
        JdkCacheValueSerializer serializer = new JdkCacheValueSerializer(allowAll);

        byte[] bytes = serializer.serialize(new User("Bob", 25));

        assertEquals(new User("Bob", 25), serializer.deserialize(bytes));
    }
}
