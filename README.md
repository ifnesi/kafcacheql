# <img src="docs/imgs/mascot_blue_jay_128.png" alt="KafCacheQL mascot, a blue jay holding an acorn" width="64" height="64" align="center"> KafCacheQL

[![release](https://img.shields.io/github/v/release/ifnesi/kafcacheql?sort=semver)][latest-release]
[![Java](https://img.shields.io/badge/Java-21%2B-blue)](pom.xml)
[![Kafka](https://img.shields.io/badge/Kafka-3.1%2B-blue)](https://kafka.apache.org/)
[![licence](https://img.shields.io/github/license/ifnesi/kafcacheql)](LICENSE)
[![JAR](https://img.shields.io/badge/JAR-kafcacheql--jdbc--0.5.0.jar-blue)][driver-jar]

**Explore Kafka with SQL, in the database tool you already use.**

Add one JDBC JAR to DBeaver, DataGrip or a Java application. Topics become tables you can filter, join and
aggregate without writing a consumer. KafCacheQL keeps a local copy of fetched records in a SQLite file: its
cache. Repeated queries fetch only missing records. Offline queries use that copy without contacting Kafka.

Built for **ad-hoc SQL exploration, debugging, and offline querying of Kafka topics**. Each query sees a
consistent snapshot of the cached data; rerun it to fetch new records. This is not real-time streaming.

For experimentation, not recommended for production use.

Join two topics as if they were tables, with no stream processor or database server:

```sql
SELECT c.region, count(*) AS orders, round(sum(o.total_cents) / 100.0, 2) AS revenue
FROM "shop-orders" o
JOIN "shop-customers" c ON o.customer_id = c.customer_id
GROUP BY c.region
ORDER BY revenue DESC;
```

## How it works

The driver runs inside your tool. Kafka holds the source data; SQLite stores the local copy and runs your SQL.

![The driver fetches Kafka records into a local SQLite cache, then runs SQL](docs/imgs/architecture.svg)

A topic appears as a table, but its rows depend on the kind of topic:

- **Append topics** are event histories: each record is a row, including records with the same key.
- **Compacted topics** are current state: one row per key per partition, updated by newer records. A tombstone
  (a record with a null value) removes that key's row.

When you run a query:

1. The driver works out which records it needs. For an append topic, that range is the query's **window**. The
   default is the whole topic. Offset or timestamp conditions, or an optional configured window, can narrow
   it. Compacted topics are read to their end before SQL filters their state.
2. It fetches missing records and decodes them. The record's key and value remain available as JSON in `_key`
   and `_value`, after any configured transforms. Avro, JSON Schema and Protobuf schemas also supply columns
   for their fields; plain JSON columns are inferred from cached records.
3. SQLite runs your SELECT, including joins and aggregations, on the cached snapshot.

The first query can take time on a large topic. Later queries reuse the cache. You can also open an **offline
connection** to query data already cached, without Kafka or Schema Registry. A range that is missing from the
cache fails instead of returning an incomplete answer.

No separate query service is needed. Schema Registry is used for records that name a schema. KafCacheQL never
produces records or commits consumer offsets to Kafka. Besides SELECT, it accepts only a few [cache
statements](docs/sql.md#cache-statements) that list, describe, sync or drop topics in the local cache, or show
how far it is behind Kafka. The
cache is an unencrypted local copy; see [cache security](docs/configuration.md#cache-security). Optional
[record transforms](docs/transforms.md) drop or mask private fields before they reach that copy.

## Why KafCacheQL

**Why not Flink SQL or ksqlDB?** They're stream-processing engines, built for continuous queries that run on
a cluster and write results back to Kafka. Both can answer one-off queries too, ksqlDB with pull queries and
Confluent Cloud's Flink through its own JDBC driver, but they need a server or a compute pool running.
KafCacheQL needs none of that:

- **Kafka 3.1+:** Confluent Cloud, Confluent Platform 7.1+, self-managed or on a laptop. See
  [supported authentication](docs/configuration.md#authentication).
- **Nothing extra to deploy:** one JAR inside your SQL tool, and a properties file. Reading from Kafka still
  costs what any consumer's reads cost.
- **A local cache:** a rerun fetches only new records, and cached topics stay queryable offline.
- **Made for debugging:** a record that fails to decode stays a row, with its error, partition and offset.
  On topics without [transforms](docs/transforms.md), its raw bytes and headers stay too.
- **Your own commands:** save the queries you run every day as [user commands](docs/commands.md), SQL files
  with typed arguments, and run them by name from the command line: `/tail shop-orders 5`.

How much the cache saves, for a 3-million-record topic on one machine with a local broker (single runs, not a
benchmark; see the [measurements](docs/performance.md)):

| Query | Time | Records fetched from Kafka |
|---|---:|---:|
| First query, empty cache | 18.9 s | 3,000,000 |
| The same query again | 1.09 s | 0 |
| Again, after 1,000 new records | 2.09 s | 1,000 |
| Offline, without Kafka | 1.09 s | 0 |

From a terminal: build the driver, start the [web-store demo](demo/README.md), then query its topics with the
[command line](docs/cli.md). Give it a settings file that names the brokers, and you're connected:

```sh
alias kafcacheql='java -jar ~/.kafcacheql/kafcacheql-jdbc.jar'
kafcacheql ~/.kafcacheql/local.properties
```

Keep one settings file per cluster and switch by name: `kafcacheql ~/.kafcacheql/cloud.properties`.

![Building the driver, starting the demo, its topics in Control Center, then kafcacheql 0.5.0 running help with the user commands, SHOW TABLES, DESCRIBE, SHOW LAG, help stats and /stats, follow with new orders arriving until Ctrl-C, mode line, help tail and /tail](docs/imgs/kafcacheql-cli-demo.gif)

Queries you run often become [user commands](docs/commands.md): a SQL file in `~/.kafcacheql/commands/` with
typed placeholders, run by name with arguments, listed by `help` and completed by TAB. Five
[examples](examples/commands/) come with the repository:

```text
kafcacheql> help tail
/tail <table> [<int>=20]

-- Last records by partition offset
SELECT * FROM ${1:table} ORDER BY _offset DESC LIMIT ${2:int=20};

kafcacheql> /tail shop-orders 5
```

They work from scripts too: `kafcacheql ~/.kafcacheql/local.properties '/stats shop-orders'`.

To watch new records arrive, like `tail -f`, put `follow` in front of a query or command. It reruns it until
Ctrl-C and prints only rows it hasn't shown yet: `follow /last shop-orders`, or `follow 5 SELECT ...;` every
5 seconds. See [Follow new records](docs/cli.md#follow-new-records).

The same `shop-customers` topic in three tools. In Confluent Control Center:

![Confluent Control Center showing shop-customers keys and values](docs/imgs/control-center-shop-customers.png)

In DBeaver, with schema fields exposed as columns:

![DBeaver showing shop-customers with customer_id, name and region columns](docs/imgs/dbeaver-shop-customers.png)

And in DataGrip:

![DataGrip showing shop-customers and the topic list](docs/imgs/datagrip-shop-customers.png)

These topics come from the [web-store demo](demo/README.md).

## Quick start

This sets up a small customer-and-order dataset and answers an order summary in your SQL editor.

You need Git, Docker Compose and [DBeaver](https://dbeaver.io/) or
[DataGrip](https://www.jetbrains.com/datagrip/), running on Java 21 or newer. KafCacheQL supports Kafka 3.1+;
the bundled stack uses Confluent Platform 8.4.0.

### 1. Start the stack

The stack provides Kafka, Schema Registry and Control Center for inspecting the original records. Get the
repository and start the stack from its top folder, `kafcacheql`:

```sh
git clone https://github.com/ifnesi/kafcacheql.git
cd kafcacheql
docker compose up -d
```

Wait for Kafka on `localhost:9092` and Schema Registry on <http://localhost:8081>. Control Center is at
<http://localhost:9021>.

### 2. Download the driver

The driver is one self-contained JAR, with native libraries for Linux, macOS and Windows on x86-64 and ARM64.
Download version 0.5.0, `kafcacheql-jdbc-0.5.0.jar`, from the [v0.5.0
release](https://github.com/ifnesi/kafcacheql/releases/tag/v0.5.0), and save it where your tool can load it:

```sh
mkdir -p ~/.kafcacheql
curl -fL -o ~/.kafcacheql/kafcacheql-jdbc.jar \
  https://github.com/ifnesi/kafcacheql/releases/download/v0.5.0/kafcacheql-jdbc-0.5.0.jar
```

To check the download, compare its SHA-256 hash with the one published with the release; the two must match
(on macOS, use `shasum -a 256` instead of `sha256sum`):

```sh
sha256sum ~/.kafcacheql/kafcacheql-jdbc.jar
curl -fsSL https://github.com/ifnesi/kafcacheql/releases/download/v0.5.0/kafcacheql-jdbc-0.5.0.jar.sha256
```

Saving it without the version keeps your tool's settings the same when you upgrade. Upgrading from 0.1.0?
Its cache format is older: close your tools and delete the cache file, by default
`~/.kafcacheql/<cluster-id>.db`; the next query fetches the data again.

### 3. Add sample data and settings

Create the [customers and orders sample topics](docs/sample-topics.md#customers-and-orders): customer state
and order history, linked by customer ID. Create `~/.kafcacheql/local.properties` so the driver can find the
brokers and the topics' Avro schemas:

```properties
bootstrap.servers=localhost:9092
schema.registry.url=http://localhost:8081
```

### 4. Connect and query

In DBeaver, create a **Generic** JDBC driver, add the copied JAR and select `KafCacheQLDriver` with **Find
Class**. Connect to `localhost:9092` with the settings file above. [Step-by-step DBeaver and DataGrip
setup](docs/tools.md). From a terminal, the same file is all the [command line](docs/cli.md) needs:
`java -jar ~/.kafcacheql/kafcacheql-jdbc.jar ~/.kafcacheql/local.properties`.

Open an SQL editor to group the orders by status and total their amounts:

```sql
SELECT status, count(*) AS orders, sum(amount) AS total
FROM "orders"
GROUP BY status;
```

The sample data returns two paid orders, one new order and one shipped order. Refresh the tool's navigator
after this query to see the schema fields as columns.

**Before you try a large topic:** a query with no `_offset` or `_timestamp` condition reads the whole topic
the first time, even with `LIMIT 100`, and so does double-clicking a table in DBeaver. For append topics,
limit what is fetched with a condition such as `WHERE _timestamp >= (unixepoch() - 900) * 1000`, a tail query
for the last records, or a default window such as `append.default.window=1h` in the settings file. Compacted
topics are always read to their full current state. See [what a query reads](docs/sql.md#what-a-query-reads).

## Go further

- [SQL reference and examples](docs/sql.md): joins, JSON, offset ranges and tail queries.
- [Command line](docs/cli.md): run SQL from a terminal or a script, follow new records as they arrive, and
  keep a cache warm with `SYNC`.
- [User commands](docs/commands.md): your own `/name` SQL shortcuts, with typed and optional arguments.
- [Configuration](docs/configuration.md): authentication, windows, parallel fetching, cache limits and offline
  use.
- [DBeaver and DataGrip](docs/tools.md): driver setup and replacing the JAR safely.
- [Record transforms](docs/transforms.md): drop or mask private fields before caching, with settings or Java.
- [JDBC behavior and permissions](docs/jdbc.md): which actions contact Kafka or Schema Registry.
- [Sample topics](docs/sample-topics.md): Avro, plain JSON and JSON Schema data to try.
- [Web-store demo](demo/README.md): related topics, privacy examples and charts in Apache Zeppelin.
- [Performance measurements](docs/performance.md): cold queries, cache reuse and parallel fetching.

### Ask an AI agent

The repository carries a skill for AI coding agents, `kafcacheql-ask`, in two copies:
`.claude/skills/` for Claude Code and `.agents/skills/` for agents that read that folder, such as Codex. Open
a session in your clone and ask, for example, "how do I connect to Confluent Cloud?" or "write me a settings
file that masks the email field". It answers from these documents, names the section behind each claim, and
says when the documentation doesn't cover something. It changes no files, and drafts settings files with
placeholders instead of real credentials. Check its answers as you would a colleague's.

## Development

Building needs Java 21+ and Maven 3.9+. From the repository's top folder, `kafcacheql`, build the JAR and copy
it where your tool loads it; tools keep the loaded file open, so a rebuild in `target/` would break them:

```sh
mvn package -DskipTests
cp target/kafcacheql-jdbc.jar ~/.kafcacheql/kafcacheql-jdbc.jar
```

Run the automated checks against the local stack, or run only the unit tests without Docker:

```sh
mvn verify                 # unit and integration tests
mvn verify -DskipITs        # unit tests only; no Docker needed
```

Integration tests create uniquely named topics and may leave them behind. The stack's Kafka data lives in its
containers: `docker compose down` discards it.

Before a release, add the security checks: [OWASP
Dependency-Check](https://owasp.org/www-project-dependency-check/) compares the libraries with known
vulnerabilities, and [SpotBugs](https://spotbugs.github.io/) with [Find Security
Bugs](https://find-sec-bugs.github.io/) reads the driver's own code:

```sh
mvn -Psecurity verify
```

The first run downloads the vulnerability database from the
[NVD](https://nvd.nist.gov/developers/request-an-api-key), which takes about 40 minutes without an API key;
later runs fetch only updates. With a free key, set `NVD_API_KEY` in your environment and the download takes
minutes. Findings already reviewed, and why each one doesn't apply or is accepted, are in
[config/](config/).

## License

[Apache License 2.0](LICENSE)

[latest-release]: https://github.com/ifnesi/kafcacheql/releases/latest
[driver-jar]: https://github.com/ifnesi/kafcacheql/releases/download/v0.5.0/kafcacheql-jdbc-0.5.0.jar
