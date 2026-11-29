package io.github.ifnesi.kafcacheql.driver;

import io.github.ifnesi.kafcacheql.cache.StorageDdl;
import io.github.ifnesi.kafcacheql.testkit.TestStack;
import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;

/** A real JDBC cache user, held open until the parent closes it (or kills this JVM). */
public final class CacheUsersProcess {
    private CacheUsersProcess() {}

    public static void main(String[] args) throws Exception {
        var properties = new Properties();
        try (var input = Files.newBufferedReader(Path.of(args[0]))) { properties.load(input); }
        var commands = new BufferedReader(new InputStreamReader(System.in));
        System.out.println("READY");
        if (!"open".equals(commands.readLine())) throw new AssertionError("Missing opening barrier");
        if (args[2].equals("gate")) {
            try (var channel = java.nio.channels.FileChannel.open(Path.of(properties.getProperty("cache.path") + ".users"),
                    java.nio.file.StandardOpenOption.READ, java.nio.file.StandardOpenOption.WRITE);
                 var gate = channel.lock(0, 1, false)) {
                System.out.println("GATE"); commands.readLine();
            }
            return;
        }
        try (var c = DriverManager.getConnection("jdbc:kafcacheql://" + TestStack.BOOTSTRAP, properties)) {
            System.out.println("OPEN");
            while ("query".equals(commands.readLine())) {
                try (var s = c.createStatement(); var r = s.executeQuery("SELECT n FROM " + StorageDdl.quote(args[1]))) {
                    if (!r.next() || r.getInt(1) != 7 || r.next()) throw new AssertionError("Wrong cached records");
                    System.out.println("ROW 7");
                }
            }
        } catch (SQLException e) {
            io.github.ifnesi.kafcacheql.testkit.SqlErrors.assertReadable(e.getMessage());
            System.out.println("REFUSED " + e.getSQLState() + " " + e.getMessage());
        }
    }
}
