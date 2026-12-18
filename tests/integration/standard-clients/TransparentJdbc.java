import java.sql.DriverManager;
import java.sql.SQLException;

public final class TransparentJdbc {
    public static void main(String[] args) throws Exception {
        var env = System.getenv();
        var url = "jdbc:postgresql://" + env.get("PGHOST") + ":" + env.get("PGPORT")
                + "/" + env.get("PGDATABASE");
        try (var conn = DriverManager.getConnection(url, env.get("PGUSER"), env.get("PGPASSWORD"))) {
            conn.setAutoCommit(false);
            if ("1".equals(env.get("P10_READ"))) {
                try (var select = conn.prepareStatement("SELECT amount FROM accounts WHERE id=?");
                     var update = conn.prepareStatement("UPDATE accounts SET amount=amount+? WHERE id=?")) {
                    select.setLong(1, 1);
                    try (var rows = select.executeQuery()) {
                        if (!rows.next() || rows.getInt(1) != 100 || rows.next())
                            throw new IllegalStateException("Ожидался amount 100");
                    }
                    update.setShort(1, (short) 0);
                    update.setLong(2, 1);
                    if (update.executeUpdate() != 1)
                        throw new IllegalStateException("Ожидалась одна строка");
                }
                conn.commit();
                System.out.println("SELECT 100 / UPDATE / COMMIT " + conn.getMetaData().getDriverVersion());
                return;
            }
            try (var statement = conn.prepareStatement(
                    "INSERT INTO accounts(id,shard,amount) VALUES(?,?,?)")) {
                statement.setLong(1, Long.parseLong(env.getOrDefault("P10_ROW_ID", "51")));
                statement.setInt(2, 2);
                statement.setShort(3, (short) 4);
                if (statement.executeUpdate() != 1)
                    throw new IllegalStateException("Ожидалась одна строка");
                System.out.println("STATEMENT 1");
            }
            conn.commit();
            System.out.println("COMMIT " + conn.getMetaData().getDriverVersion());
        } catch (SQLException err) {
            System.err.println("SQLSTATE " + err.getSQLState());
            System.exit(2);
        }
    }
}
