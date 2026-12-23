# PKDB Connector/J

PKDB Connector/J is a PKDB-compatible replacement for MariaDB Connector/J.
It keeps the upstream `org.mariadb.jdbc` Java package names, so applications
can replace the MariaDB driver with the PKDB driver without changing JDBC
driver code.

Applications can explicitly load the PKDB driver with:

```java
Class.forName("cn.pingkai.pkdb.jdbc.Driver");
```

## Obtaining the driver

For Java 17 and newer, download the driver JAR from the
[PKDB Connector/J releases](https://github.com/pingkaicloud/pkdb-connector-j/releases)
or add it through Maven:

```xml
<dependency>
    <groupId>cn.pingkai.jdbc</groupId>
    <artifactId>pkdb-java-client</artifactId>
    <version>1.0.0</version>
</dependency>
```

For Java 8 compatibility, use the PKDB build published for the 3.5 branch.
