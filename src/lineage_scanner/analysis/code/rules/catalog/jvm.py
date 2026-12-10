"""Java / Scala / Kotlin / Groovy: JDBC, JPA, Spring, Java IO, Kafka, HTTP clients.

Spark rules are language-agnostic and live in :mod:`.python`.
"""

from __future__ import annotations

from lineage_scanner.analysis.code.rules.catalog._dsl import (
    FILE_MODE,
    HTTP,
    READ,
    REF,
    SQL,
    WRITE,
    CallRule,
    F,
    K,
    P,
    methods,
    rule,
    scoped,
)

JDBC_RULES: tuple[CallRule, ...] = (
    rule("jdbc.connection", ("DriverManager.getConnection", "*.DriverManager.getConnection",
         "*.setJdbcUrl", "*.setUrl", "*.jdbcUrl", "*.url", "DataSourceBuilder.create().url"),
         K.DATABASE, REF, "{0}", filter=F.URI),
    rule("jdbc.statement", methods("prepareStatement", "prepareCall", "executeQuery", "executeUpdate",
         "executeLargeUpdate", "addBatch", "nativeQuery", "createQuery", "createNativeQuery",
         "createSQLQuery", "queryForObject", "queryForList", "queryForMap", "queryForRowSet",
         "queryForStream", "queryForLong", "batchUpdate", "sqlQuery", "rawQuery", "execSQL",
         "createStatement().executeQuery", "createStatement().executeUpdate"),
         K.TABLE, SQL, "{*}", filter=F.SQL),
    rule("jpa.table", ("@Table", "@javax.persistence.Table", "@jakarta.persistence.Table",
         "@Entity", "@TableName", "@Document", "@Container"), K.TABLE, REF,
         "{name|value|collection|containerName|0}", filter=F.TABLE),
    rule("jpa.query", ("@Query", "@NamedQuery", "@NamedNativeQuery", "@Select", "@Insert", "@Update",
         "@Delete", "@SqlQuery", "@SqlUpdate", "@SqlBatch", "@Sql"), K.TABLE, SQL,
         "{value|query|nativeQuery|0}", filter=F.SQL),
    rule("csharp.table_attribute", ("Table",), K.TABLE, REF, "{Name|0}", filter=F.TABLE,
         languages=("csharp",)),
)  # fmt: skip

JVM_IO_RULES: tuple[CallRule, ...] = (
    rule("java.io.read", ("FileReader", "FileInputStream", "*.FileReader", "*.FileInputStream", "Scanner",
         "java.util.Scanner", "FileSource", "ZipFile", "*.CSVReader", "CSVReader"), K.FILE, READ, "{0}",
         filter=F.PATH),
    rule("java.io.write", ("FileWriter", "FileOutputStream", "PrintWriter", "PrintStream", "*.FileWriter",
         "*.FileOutputStream", "*.CSVWriter", "CSVWriter"), K.FILE, WRITE, "{0}", filter=F.PATH),
    rule("java.io.random", ("RandomAccessFile", "*.RandomAccessFile"), K.FILE, FILE_MODE, "{0}",
         mode_arg="{1}", filter=F.PATH),
    rule("java.nio.read", ("Files.readAllLines", "Files.readString", "Files.readAllBytes",
         "Files.newBufferedReader", "Files.newInputStream", "Files.lines", "Files.list", "Files.walk"),
         K.FILE, READ, "{0}", filter=F.PATH),
    rule("java.nio.write", ("Files.write", "Files.writeString", "Files.newBufferedWriter",
         "Files.newOutputStream", "Files.createFile", "Files.delete", "Files.deleteIfExists"),
         K.FILE, WRITE, "{0}", filter=F.PATH),
    rule("java.nio.copy_src", ("Files.copy", "Files.move"), K.FILE, READ, "{0}", filter=F.PATH),
    rule("java.nio.copy_dst", ("Files.copy", "Files.move"), K.FILE, WRITE, "{1}", filter=F.PATH),
    rule("kotlin.file.read", ("*File().readText", "*File().readLines", "*File().readBytes",
         "*File().bufferedReader", "*File().inputStream", "*File().forEachLine", "*File().useLines",
         "*File().reader"), K.FILE, READ, "{^0}", filter=F.PATH),
    rule("kotlin.file.write", ("*File().writeText", "*File().appendText", "*File().writeBytes",
         "*File().bufferedWriter", "*File().outputStream", "*File().printWriter", "*File().writer"),
         K.FILE, WRITE, "{^0}", filter=F.PATH),
    rule("scala.source", ("Source.fromFile", "scala.io.Source.fromFile", "io.Source.fromFile"), K.FILE,
         READ, "{0}", filter=F.PATH),
    rule("scala.source_url", ("Source.fromURL", "scala.io.Source.fromURL"), K.API, READ, "{0}",
         filter=F.URL),
)  # fmt: skip

JVM_MESSAGING_RULES: tuple[CallRule, ...] = (
    rule("kafka.listener", ("@KafkaListener",), K.STREAM, READ, "{topics|topicPattern|0}", system="kafka"),
    rule("kafka.record", ("ProducerRecord", "*.ProducerRecord", "FutureRecord.to", "BaseRecord.to",
         "*ProducerMessage", "kafka.Message"), K.STREAM, WRITE, "{topic|Topic|0}", system="kafka",
         filter=F.TABLE),
    rule("kafka.reader_config", ("kafka.ReaderConfig", "kafka.NewReader"), K.STREAM, READ, "{Topic}",
         system="kafka"),
    rule("kafka.writer_config", ("kafka.WriterConfig", "kafka.NewWriter", "kafka.Writer"), K.STREAM, WRITE,
         "{Topic}", system="kafka"),
    rule("kafka.partition", methods("ConsumePartition", "assign"), K.STREAM, READ, "{topic|0}",
         system="kafka", filter=F.TABLE, priority=P.GENERIC),
    rule("jms.listener", ("@RabbitListener", "@JmsListener", "@SqsListener", "@StreamListener",
         "@ServiceBusListener"), K.QUEUE, READ, "{queues|destination|value|0}"),
    rule("jms.send", methods("convertAndSend", "send", prefixes=("*abbitTemplate.", "*msTemplate.",
         "*essagingTemplate.")), K.QUEUE, WRITE, "{0}"),
)  # fmt: skip

JVM_HTTP_RULES: tuple[CallRule, ...] = (
    rule("spring.rest_template", methods("getForObject", "getForEntity", "postForObject", "postForEntity",
         "postForLocation", "put", "delete", "patchForObject", "exchange",
         prefixes=("*estTemplate.", "*estTemplate().", "*estOperations.")), K.API, HTTP, "{0}",
         filter=F.URL_OR_PATH),
    rule("spring.webclient", ("*.get().uri", "*.post().uri", "*.put().uri", "*.delete().uri",
         "*.patch().uri", "*.method().uri"), K.API, READ, "{0}", filter=F.URL_OR_PATH),
    rule("spring.webclient_write", ("*.post().uri", "*.put().uri", "*.delete().uri", "*.patch().uri"),
         K.API, WRITE, "{0}", filter=F.URL_OR_PATH),
    rule("http.builder_url", ("*Builder().url", "*.newBuilder", "HttpRequest.newBuilder", "*.uri",
         "*Request.Builder().url"), K.API, READ, "{0}", filter=F.URL),
    rule("feign.client", ("@FeignClient", "@RegisterRestClient", "@HttpExchange"), K.API, REF,
         "{url|baseUri|configKey|value|0}"),
    rule("endpoint.spring", ("@GetMapping", "@PostMapping", "@PutMapping", "@DeleteMapping",
         "@PatchMapping", "@RequestMapping", "@Path", "@GET", "@POST"), K.API, REF, "{value|path|0}",
         filter=F.ROUTE, role="provides"),
)  # fmt: skip

JVM = ("java", "scala", "kotlin", "groovy", "clojure")

RULES: tuple[CallRule, ...] = (
    *scoped(JVM, JDBC_RULES),
    *scoped(JVM, JVM_IO_RULES),
    *JVM_MESSAGING_RULES,
    *scoped(JVM, JVM_HTTP_RULES),
)
