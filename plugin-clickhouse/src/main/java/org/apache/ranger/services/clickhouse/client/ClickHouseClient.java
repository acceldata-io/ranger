/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ranger.services.clickhouse.client;

import java.io.Closeable;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.plugin.client.BaseClient;
import org.apache.ranger.plugin.client.HadoopException;
import org.apache.ranger.plugin.util.PasswordUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plain JDBC client used by Ranger Admin for ClickHouse Test Connection and lookups.
 * All user-supplied values are bound as statement parameters.
 */
public class ClickHouseClient implements Closeable {
    private static final Logger LOG = LoggerFactory.getLogger(ClickHouseClient.class);

    public static final String CONFIG_USERNAME     = "username";
    public static final String CONFIG_PASSWORD     = "password";
    public static final String CONFIG_DRIVER_CLASS = "jdbc.driverClassName";
    public static final String CONFIG_JDBC_URL     = "jdbc.url";

    private static final int    LOGIN_TIMEOUT_SEC = 5;
    private static final int    QUERY_TIMEOUT_SEC = 10;
    private static final String ERR_MSG           = " You can still save the repository and start creating policies, but you would not be able to use autocomplete for resource names. Check ranger_admin.log for more info.";

    private final Connection con;

    public ClickHouseClient(String serviceName, Map<String, String> configs) throws HadoopException {
        String driverClass = configs.get(CONFIG_DRIVER_CLASS);
        String url         = configs.get(CONFIG_JDBC_URL);
        String userName    = configs.get(CONFIG_USERNAME);
        String password    = configs.get(CONFIG_PASSWORD);

        if (StringUtils.isBlank(url)) {
            throw error("jdbc.url must not be empty", null, CONFIG_JDBC_URL);
        }
        if (StringUtils.isBlank(driverClass)) {
            throw error("jdbc.driverClassName must not be empty", null, CONFIG_DRIVER_CLASS);
        }

        try {
            Class.forName(driverClass.trim());
        } catch (Throwable t) {
            throw error("Unable to load JDBC driver class [" + driverClass + "]", t, CONFIG_DRIVER_CLASS);
        }

        String decrypted = null;
        if (password != null) {
            try {
                decrypted = PasswordUtils.decryptPassword(password);
            } catch (Exception e) {
                LOG.debug("Password decryption failed; using the received password string");
            }
            if (decrypted == null) {
                decrypted = password;
            }
        }

        try {
            DriverManager.setLoginTimeout(LOGIN_TIMEOUT_SEC);
            con = DriverManager.getConnection(url.trim(), userName, decrypted);
        } catch (Throwable t) {
            LOG.error("Unable to connect to ClickHouse for service [{}]", serviceName, t);
            throw error("Unable to connect to ClickHouse", t, CONFIG_JDBC_URL);
        }
    }

    public static Map<String, Object> connectionTest(String serviceName, Map<String, String> configs) throws HadoopException {
        Map<String, Object> ret = new HashMap<>();

        try (ClickHouseClient client = new ClickHouseClient(serviceName, configs)) {
            client.query("SELECT 1");
            String msg = "ConnectionTest Successful";
            BaseClient.generateResponseDataMap(true, msg, msg, null, null, ret);
        }

        return ret;
    }

    public List<String> getDatabaseList(String prefix, List<String> exclude) throws HadoopException {
        return query("SELECT name FROM system.databases WHERE name LIKE ? ORDER BY name", exclude, likePrefix(prefix));
    }

    public List<String> getTableList(String prefix, List<String> databases, List<String> exclude) throws HadoopException {
        List<String> ret = new ArrayList<>();

        if (databases != null) {
            for (String db : databases) {
                ret.addAll(query("SELECT name FROM system.tables WHERE database = ? AND name LIKE ? ORDER BY name", exclude, db, likePrefix(prefix)));
            }
        }

        return ret;
    }

    public List<String> getColumnList(String prefix, List<String> databases, List<String> tables, List<String> exclude) throws HadoopException {
        List<String> ret = new ArrayList<>();

        if (databases != null && tables != null) {
            for (String db : databases) {
                for (String tbl : tables) {
                    ret.addAll(query("SELECT name FROM system.columns WHERE database = ? AND table = ? AND name LIKE ? ORDER BY name", exclude, db, tbl, likePrefix(prefix)));
                }
            }
        }

        return ret;
    }

    @Override
    public void close() {
        try {
            if (con != null) {
                con.close();
            }
        } catch (SQLException e) {
            LOG.warn("Unable to close ClickHouse connection", e);
        }
    }

    private List<String> query(String sql, String... params) throws HadoopException {
        return query(sql, null, params);
    }

    private List<String> query(String sql, List<String> exclude, String... params) throws HadoopException {
        List<String> ret = new ArrayList<>();

        try (PreparedStatement stmt = con.prepareStatement(sql)) {
            stmt.setQueryTimeout(QUERY_TIMEOUT_SEC);

            for (int i = 0; i < params.length; i++) {
                stmt.setString(i + 1, params[i]);
            }

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String value = rs.getString(1);

                    if (exclude == null || !exclude.contains(value)) {
                        ret.add(value);
                    }
                }
            }
        } catch (SQLException e) {
            throw error("Unable to execute SQL [" + sql + "]", e, null);
        }

        return ret;
    }

    /** Escapes LIKE wildcards in user input and appends a trailing '%'. */
    private static String likePrefix(String input) {
        String s = input == null ? "" : input.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_");

        return s + "%";
    }

    private static HadoopException error(String msgDesc, Throwable cause, String fieldName) {
        HadoopException ex = new HadoopException(msgDesc, cause);

        ex.generateResponseDataMap(false, cause != null ? BaseClient.getMessage(cause) : msgDesc, msgDesc + ERR_MSG, null, fieldName);

        return ex;
    }
}
