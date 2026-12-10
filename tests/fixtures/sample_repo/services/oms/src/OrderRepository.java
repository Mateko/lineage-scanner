package com.quant.oms;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.*;
import java.util.Arrays;
import javax.persistence.Entity;
import javax.persistence.Table;

@Entity
@Table(name = "oms.orders")
public class OrderRepository {
    private static final String INSERT_FILL =
        "INSERT INTO oms.fills (order_id, qty, price) " +
        "SELECT order_id, qty, price FROM oms.exec_reports WHERE processed = false";

    public void sync() throws Exception {
        Connection conn = DriverManager.getConnection("jdbc:postgresql://oms-db.prod:5432/oms?user=svc&password=pw");
        PreparedStatement stmt = conn.prepareStatement(INSERT_FILL);
        stmt.executeUpdate();
        ResultSet limits = conn.createStatement().executeQuery("SELECT book, max_notional FROM risk.limits");
        Files.readAllLines(Paths.get("/etc/oms", "venues.csv"));
        consumer.subscribe(Arrays.asList("exec.reports.v1"));
        kafkaTemplate.send("orders.accepted.v1", payload);
    }
}
