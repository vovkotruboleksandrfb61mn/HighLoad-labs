package com.highload.likes;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.MapLoaderLifecycleSupport;
import com.hazelcast.map.MapStore;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A minimal MapStore for the table {@code user_likes (user_id bigint PRIMARY
 * KEY, likes bigint)} over plain JDBC (Task Adv 1 extras), to compare with
 * the generic MapStore, which goes through Hazelcast's SQL engine.
 *
 * <p>All maps that use it on a member share one pool of at most
 * {@link #POOL_SIZE} autocommit connections per JDBC URL, each with the
 * three statements prepared once; a call borrows one and gives it back. (A
 * first version kept a connection per calling thread and, over many maps
 * and partition threads, ran PostgreSQL out of connections.)
 * {@code store} is one upsert, {@code storeAll} one JDBC batch. Map
 * properties: {@code jdbc-url}, {@code user}.
 */
public class LikesMapStore implements MapStore<Long, Long>, MapLoaderLifecycleSupport {
    private static final String UPSERT =
            "INSERT INTO user_likes (user_id, likes) VALUES (?, ?) "
                    + "ON CONFLICT (user_id) DO UPDATE SET likes = EXCLUDED.likes";
    private static final String SELECT = "SELECT likes FROM user_likes WHERE user_id = ?";
    private static final String DELETE = "DELETE FROM user_likes WHERE user_id = ?";

    /** Connections per member and JDBC URL, shared by every map. */
    static final int POOL_SIZE = 10;
    private static final ConcurrentHashMap<String, Pool> POOLS = new ConcurrentHashMap<>();

    private Pool pool;

    /** One connection and its prepared statements. */
    private static final class Statements {
        final Connection connection;
        final PreparedStatement upsert;
        final PreparedStatement select;
        final PreparedStatement delete;

        Statements(Connection connection) throws SQLException {
            this.connection = connection;
            this.upsert = connection.prepareStatement(UPSERT);
            this.select = connection.prepareStatement(SELECT);
            this.delete = connection.prepareStatement(DELETE);
        }
    }

    /** At most POOL_SIZE connections, opened on demand. */
    private static final class Pool {
        private final String url;
        private final String user;
        private final BlockingQueue<Statements> idle = new ArrayBlockingQueue<>(POOL_SIZE);
        private int opened;

        Pool(String url, String user) {
            this.url = url;
            this.user = user;
        }

        Statements borrow() throws SQLException {
            Statements free = idle.poll();
            if (free != null) {
                return free;
            }
            synchronized (this) {
                if (opened < POOL_SIZE) {
                    opened++;
                    try {
                        return new Statements(DriverManager.getConnection(url, user, null));
                    } catch (SQLException e) {
                        opened--;
                        throw e;
                    }
                }
            }
            try {
                return idle.take();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new SQLException("interrupted while waiting for a connection", e);
            }
        }

        void giveBack(Statements statements) {
            idle.offer(statements);
        }

        /** A broken connection is closed and not given back. */
        void discard(Statements statements) {
            try {
                statements.connection.close();
            } catch (SQLException ignored) {
                // already broken
            }
            synchronized (this) {
                opened--;
            }
        }
    }

    @Override
    public void init(HazelcastInstance instance, Properties properties, String mapName) {
        String url = properties.getProperty("jdbc-url");
        String user = properties.getProperty("user");
        pool = POOLS.computeIfAbsent(url + "|" + user, key -> new Pool(url, user));
    }

    @Override
    public void destroy() {
    }

    /** Runs {@code body} on a borrowed connection; a connection that failed is dropped. */
    private <T> T withStatements(SqlBody<T> body) {
        Statements current;
        try {
            current = pool.borrow();
        } catch (SQLException e) {
            throw new IllegalStateException("cannot connect to the database", e);
        }
        try {
            T result = body.run(current);
            pool.giveBack(current);
            return result;
        } catch (SQLException e) {
            pool.discard(current);
            throw new IllegalStateException(e);
        }
    }

    private interface SqlBody<T> {
        T run(Statements statements) throws SQLException;
    }

    @Override
    public void store(Long key, Long value) {
        withStatements(s -> {
            s.upsert.setLong(1, key);
            s.upsert.setLong(2, value);
            return s.upsert.executeUpdate();
        });
    }

    @Override
    public void storeAll(Map<Long, Long> entries) {
        withStatements(s -> {
            for (Map.Entry<Long, Long> entry : entries.entrySet()) {
                s.upsert.setLong(1, entry.getKey());
                s.upsert.setLong(2, entry.getValue());
                s.upsert.addBatch();
            }
            return s.upsert.executeBatch();
        });
    }

    @Override
    public void delete(Long key) {
        withStatements(s -> {
            s.delete.setLong(1, key);
            return s.delete.executeUpdate();
        });
    }

    @Override
    public void deleteAll(Collection<Long> keys) {
        for (Long key : keys) {
            delete(key);
        }
    }

    @Override
    public Long load(Long key) {
        return withStatements(s -> {
            s.select.setLong(1, key);
            try (ResultSet rows = s.select.executeQuery()) {
                return rows.next() ? rows.getLong(1) : null;
            }
        });
    }

    @Override
    public Map<Long, Long> loadAll(Collection<Long> keys) {
        Map<Long, Long> result = new HashMap<>();
        for (Long key : keys) {
            Long value = load(key);
            if (value != null) {
                result.put(key, value);
            }
        }
        return result;
    }

    /** Nothing is loaded up front: read-through only, like the generic maps. */
    @Override
    public Iterable<Long> loadAllKeys() {
        return null;
    }
}
