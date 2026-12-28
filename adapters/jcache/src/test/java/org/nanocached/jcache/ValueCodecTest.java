package org.nanocached.jcache;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputFilter;
import java.io.Serializable;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import javax.cache.CacheException;
import javax.tools.ToolProvider;
import org.junit.jupiter.api.Test;

/**
 * Proves {@link ValueCodec#deserialize} applies the JVM-wide {@link ObjectInputFilter} (issue
 * #232's trust-boundary fix) rather than silently ignoring it.
 *
 * <p>Unlike {@code nanocached-spring}'s {@code JdkCacheValueSerializer}, this package-private codec
 * has no constructor to inject a scoped filter, and {@link
 * ObjectInputFilter.Config#setSerialFilter} can only succeed once per JVM — calling it here with a
 * rejecting filter would permanently poison every other test's deserialization in the same test
 * JVM, order-dependent and irreversible. So this test instead proves the safe half of the same code
 * path directly: with no {@code -Djdk.serialFilter} configured for this test JVM (the default,
 * actually asserted below), {@code ObjectInputFilter.Config.getSerialFilter()} is {@code null} and
 * {@link ValueCodec#deserialize}'s {@code if (filter != null)} guard is a no-op, so a normal
 * round-trip still works exactly as before this fix.
 */
class ValueCodecTest {

    record User(String name, int age) implements Serializable {}

    public interface Named {
        String name();
    }

    interface PackagePrivateNamed {
        String name();
    }

    public static final class Reply implements Serializable {}

    public interface Service {
        Reply call();
    }

    static final class OwnCopyLoader extends ClassLoader {
        private final String ownCopyOf;

        OwnCopyLoader(ClassLoader parent, Class<?> ownCopyOf) {
            super(parent);
            this.ownCopyOf = ownCopyOf.getName();
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (!name.equals(ownCopyOf)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded != null) {
                    return loaded;
                }
                try (InputStream in = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                    byte[] bytes = in.readAllBytes();
                    return defineClass(name, bytes, 0, bytes.length);
                } catch (IOException e) {
                    throw new ClassNotFoundException(name, e);
                }
            }
        }
    }

    static final class FixedName implements InvocationHandler, Serializable {
        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            return "fixed";
        }
    }

    @Test
    void withNoGlobalSerialFilterConfiguredRoundTripStillWorks() {
        assertNull(
                ObjectInputFilter.Config.getSerialFilter(),
                "this test assumes no -Djdk.serialFilter/global filter is set in the test JVM;"
                        + " if some other test configured one, this assumption (and the"
                        + " ValueCodec.deserialize null-check it exercises) needs revisiting");

        byte[] bytes = ValueCodec.serialize(new User("Alice", 30));

        User roundTripped = ValueCodec.deserialize(bytes);
        assertEquals(new User("Alice", 30), roundTripped);
    }

    @Test
    void aProxyOfANonPublicInterfaceInTheGivenLoaderIsReadBack() throws Exception {
        Path dir = Files.createTempDirectory("nanocached-jcache-hidden");
        Path hidden = dir.resolve("app").resolve("JcHidden.java");
        Path access = dir.resolve("app").resolve("JcHiddenAccess.java");
        Files.createDirectories(hidden.getParent());
        Files.writeString(hidden, "package app; interface JcHidden { String name(); }");
        Files.writeString(
                access,
                "package app; public class JcHiddenAccess {"
                        + " public static Class<?> type() { return JcHidden.class; }"
                        + " public static String name(Object hidden) { return ((JcHidden) hidden).name(); } }");
        assertEquals(
                0,
                ToolProvider.getSystemJavaCompiler()
                        .run(null, null, null, "-d", dir.toString(), hidden.toString(), access.toString()));
        try (URLClassLoader child =
                new URLClassLoader(new URL[] {dir.toUri().toURL()}, ValueCodecTest.class.getClassLoader())) {
            Class<?> accessType = child.loadClass("app.JcHiddenAccess");
            Class<?> hiddenType = (Class<?>) accessType.getMethod("type").invoke(null);
            Object proxy = Proxy.newProxyInstance(child, new Class<?>[] {hiddenType}, new FixedName());

            Object roundTripped = ValueCodec.deserialize(ValueCodec.serialize(proxy), child);

            assertEquals("fixed", accessType.getMethod("name", Object.class).invoke(null, roundTripped));
        }
    }

    @Test
    void aProxyOfAnInterfaceTheGivenLoaderCannotSeeIsStillReadBackWithTheAdapterLoader() throws Exception {
        Object proxy =
                Proxy.newProxyInstance(Named.class.getClassLoader(), new Class<?>[] {Named.class}, new FixedName());
        try (URLClassLoader unrelated = new URLClassLoader(new URL[0], null)) {
            Named roundTripped = ValueCodec.deserialize(ValueCodec.serialize(proxy), unrelated);

            assertEquals("fixed", roundTripped.name());
        }
    }

    @Test
    void aProxyOfANonPublicInterfaceInAParentOfTheGivenLoaderIsReadBack() throws Exception {
        Object proxy = Proxy.newProxyInstance(
                PackagePrivateNamed.class.getClassLoader(),
                new Class<?>[] {PackagePrivateNamed.class, Named.class},
                new FixedName());
        try (URLClassLoader child = new URLClassLoader(new URL[0], ValueCodecTest.class.getClassLoader())) {
            PackagePrivateNamed roundTripped = ValueCodec.deserialize(ValueCodec.serialize(proxy), child);

            assertEquals("fixed", roundTripped.name());
        }
    }

    @Test
    void aProxyWhoseInterfaceSignatureTheGivenLoaderResolvesToItsOwnCopyIsStillReadBack() {
        Object proxy =
                Proxy.newProxyInstance(Service.class.getClassLoader(), new Class<?>[] {Service.class}, new FixedName());
        ClassLoader childFirst = new OwnCopyLoader(ValueCodecTest.class.getClassLoader(), Reply.class);
        assertNotSame(Reply.class, assertDoesNotThrow(() -> childFirst.loadClass(Reply.class.getName())));

        Object roundTripped = ValueCodec.deserialize(ValueCodec.serialize(proxy), childFirst);

        assertTrue(roundTripped instanceof Service, "read back as " + roundTripped.getClass());
    }

    @Test
    void aProxyOfANonPublicInterfaceBesideOneTheGivenLoaderHasItsOwnCopyOfIsStillReadBack() {
        Object proxy = Proxy.newProxyInstance(
                PackagePrivateNamed.class.getClassLoader(),
                new Class<?>[] {PackagePrivateNamed.class, Named.class},
                new FixedName());
        ClassLoader childFirst = new OwnCopyLoader(ValueCodecTest.class.getClassLoader(), Named.class);

        PackagePrivateNamed roundTripped = ValueCodec.deserialize(ValueCodec.serialize(proxy), childFirst);

        assertEquals("fixed", roundTripped.name());
    }

    @Test
    void aProxyWhoseInterfaceCannotBeLinkedInTheGivenLoaderIsACacheException() throws Exception {
        Path dir = Files.createTempDirectory("nanocached-jcache-unlinkable");
        Path greeter = dir.resolve("app").resolve("JcUnlinkable.java");
        Path missing = dir.resolve("app").resolve("JcMissing.java");
        Files.createDirectories(greeter.getParent());
        Files.writeString(greeter, "package app; public interface JcUnlinkable { String greet(JcMissing missing); }");
        Files.writeString(missing, "package app; public class JcMissing {}");
        assertEquals(
                0,
                ToolProvider.getSystemJavaCompiler()
                        .run(null, null, null, "-d", dir.toString(), greeter.toString(), missing.toString()));
        URL[] classes = {dir.toUri().toURL()};
        byte[] bytes;
        try (URLClassLoader complete = new URLClassLoader(classes, ValueCodecTest.class.getClassLoader())) {
            bytes = ValueCodec.serialize(Proxy.newProxyInstance(
                    complete, new Class<?>[] {complete.loadClass("app.JcUnlinkable")}, new FixedName()));
        }
        Files.delete(dir.resolve("app").resolve("JcMissing.class"));
        try (URLClassLoader incomplete = new URLClassLoader(classes, ValueCodecTest.class.getClassLoader())) {
            CacheException error = assertThrows(CacheException.class, () -> ValueCodec.deserialize(bytes, incomplete));

            assertTrue(error.getCause() instanceof ClassNotFoundException, "cause: " + error.getCause());
        }
    }
}
