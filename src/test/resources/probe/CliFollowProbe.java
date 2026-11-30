import io.github.ifnesi.kafcacheql.cli.Main;
import io.github.ifnesi.kafcacheql.driver.KafCacheQLDriver;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Run the shipped CLI against real Kafka, observing JDBC run boundaries and optionally slowing the first run. */
public class CliFollowProbe {
    private static Path events;
    private static boolean slow;
    private static final AtomicInteger runs = new AtomicInteger();

    public static void main(String[] args) throws Exception {
        System.setProperty("slf4j.provider", "org.slf4j.helpers.NOP_FallbackServiceProvider");
        System.setProperty("slf4j.internal.verbosity", "ERROR");
        events = Path.of(args[0]);
        slow = Boolean.parseBoolean(args[1]);
        for (Driver driver : Collections.list(DriverManager.getDrivers())) {
            if (driver instanceof KafCacheQLDriver) DriverManager.deregisterDriver(driver);
        }
        Driver original = new KafCacheQLDriver();
        DriverManager.registerDriver(proxy(Driver.class, (self, method, arguments) -> {
            Object result = call(original, method, arguments);
            return result instanceof Connection connection ? connection(connection) : result;
        }));
        Main.main(Arrays.copyOfRange(args, 2, args.length));
    }

    private static Connection connection(Connection original) {
        return proxy(Connection.class, (self, method, arguments) -> {
            Object result = call(original, method, arguments);
            return method.getName().equals("createStatement") ? statement((Statement) result) : result;
        });
    }

    private static Statement statement(Statement original) {
        return proxy(Statement.class, new InvocationHandler() {
            private int run;

            @Override public Object invoke(Object self, Method method, Object[] arguments) throws Throwable {
                if (method.getName().equals("execute")) {
                    run = runs.incrementAndGet();
                    event("start", run);
                    if (slow && run == 1) {
                        // A controlled slow JDBC call, not a sleep used as the test's interval oracle.
                        var gate = new CountDownLatch(1);
                        CompletableFuture.delayedExecutor(3, TimeUnit.SECONDS).execute(gate::countDown);
                        gate.await();
                    }
                }
                Object result = call(original, method, arguments);
                return result instanceof ResultSet rows ? rows(rows, run) : result;
            }
        });
    }

    private static ResultSet rows(ResultSet original, int run) {
        return proxy(ResultSet.class, new InvocationHandler() {
            private boolean closed;

            @Override public Object invoke(Object self, Method method, Object[] arguments) throws Throwable {
                Object result = call(original, method, arguments);
                if (method.getName().equals("close") && !closed) {
                    closed = true;
                    // Main closes the result only after Results has printed and flushed its last row.
                    event("end", run);
                }
                return result;
            }
        });
    }

    private static void event(String kind, int run) throws Exception {
        Files.writeString(events, kind + " " + run + " " + System.nanoTime() + "\n",
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private static Object call(Object target, Method method, Object[] arguments) throws Throwable {
        try { return method.invoke(target, arguments); }
        catch (InvocationTargetException failure) { throw failure.getCause(); }
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }
}
