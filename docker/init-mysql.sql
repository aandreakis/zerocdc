CREATE TABLE demo.orders (
    id BIGINT PRIMARY KEY,
    status VARCHAR(100) CHARACTER SET utf8mb4,
    amount BIGINT NOT NULL,
    day DATE
) ENGINE=InnoDB;
INSERT INTO demo.orders VALUES
    (-2,'packed',325,'2026-05-01'),
    (7,'pending',1550,'2026-05-02'),
    (42,NULL,900,'2026-05-03');
CREATE USER 'observer'@'%' IDENTIFIED BY 'demo';
GRANT SELECT ON demo.orders TO 'observer'@'%';
