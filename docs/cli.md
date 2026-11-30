# Command line

The driver's JAR is also a command-line tool. It runs SQL against Kafka from a terminal or a script, using the
same cache and settings as your SQL editor. It needs only Java 21 or newer.

```text
java -jar kafcacheql-jdbc.jar [--mode table|line|json] <jdbc-url | settings-file> [statement ...]
java -jar kafcacheql-jdbc.jar --version
```

![Building the driver, starting the web-store demo, then kafcacheql 0.5.0 running help with the user commands, SHOW TABLES, DESCRIBE, SHOW LAG, help stats and /stats, follow with new orders arriving until Ctrl-C, mode line, help tail and /tail](imgs/kafcacheql-cli-demo.gif)

```sh
alias kafcacheql='java -jar ~/.kafcacheql/kafcacheql-jdbc.jar'
URL='jdbc:kafcacheql://localhost:9092?config.file=~/.kafcacheql/local.properties'
```

The tool takes the same [JDBC URL](configuration.md#the-url) as your SQL editor. Keep passwords and API keys
in the settings file, never in the URL or on the command line, where shell history and other users can see
them.

Or pass the settings file directly:

```sh
kafcacheql ~/.kafcacheql/local.properties
```

The file must set `bootstrap.servers`. Change the file argument to switch between settings or clusters;
paths with spaces need shell quotes. A leading `~/` also works inside quotes.

If your settings use a [Java transform](transforms.md#writing-a-java-transform), its JAR must be on the class
path. `java -jar` ignores any other class path, so name both JARs and the tool's class instead:

```sh
alias kafcacheql='java --enable-native-access=ALL-UNNAMED -cp ~/.kafcacheql/kafcacheql-jdbc.jar:/path/to/my-transforms.jar io.github.ifnesi.kafcacheql.cli.Main'
```

`--enable-native-access=ALL-UNNAMED` lets the prompt's terminal library load without a Java warning; `java
-jar` already allows it.

On Windows, separate the JARs with `;` instead of `:`.

## Run statements

The examples use the [customers and orders sample topics](sample-topics.md#customers-and-orders). Each
argument after the URL or settings file is one statement. The tool runs them in order, prints each result
and exits:

```sh
kafcacheql "$URL" 'SYNC "orders"' 'SELECT status, count(*) AS orders FROM "orders" GROUP BY status'
```

```text
table_name | fetched_records
-----------+----------------
orders     | 4
status  | orders
--------+-------
NEW     | 1
PAID    | 2
SHIPPED | 1
```

Every statement the driver accepts works here, including the [cache statements](sql.md#cache-statements):
`SHOW TABLES`, `SHOW LAG`, `DESCRIBE`, `DROP TABLE` and `SYNC`.

### Semicolons and quotes

| Where | Ends a statement |
|---|---|
| An argument on the command line | The end of the argument; no `;` needed |
| A script on standard input, or the interactive session | A `;` at the end of a line |
| `help`, `quit`, `exit` in the session | Nothing; they need no `;` |

As in any SQL, a table name that contains `-` or `.` needs double quotes: `DESCRIBE "shop-orders"`, not
`DESCRIBE shop-orders`, which fails with a syntax error that says so. `SYNC`, `SHOW TABLES` and `SHOW LAG` are
the exceptions: they take topic names and patterns with or without quotes.

To run a script, pass it on standard input. A statement ends with a `;` at the end of a line, so a `;` inside
a line, such as in a quoted value, doesn't end it:

```sh
kafcacheql "$URL" < queries.sql
```

## Interactive session

Start the tool from a terminal without a statement for a prompt. It first shows where it's connected and which
cache file it uses, the same file your SQL editor uses with the same settings. Type statements ending with
`;`, as many as you like, and `quit` or `exit` to leave (Ctrl-D works too):

```text
$ kafcacheql "$URL"
KafCacheQL 0.5.0, connected to localhost:9092
Cache: ~/.kafcacheql/MkU3OEVBNTcwNTJENDM2Qk.db
Type help for commands, quit to leave.
kafcacheql> SHOW TABLES;
...
kafcacheql> SELECT order_id, customer_id, amount FROM "orders"
       ...> WHERE status = 'PAID';
...
kafcacheql> quit
```

The cache file is named after the cluster's ID unless `cache.path` sets it. With `offline=true`, the first
line reads `KafCacheQL 0.5.0, offline (cache only)`. The banner never shows the
URL or your settings, which can hold passwords.

To see the version without starting a session or connecting, for a script or a bug report:

```sh
kafcacheql --version
```

```text
KafCacheQL 0.5.0
```

Type `help` for the statements and keys. It repeats the banner first, so it also tells you the version,
where you're connected and which cache file the session uses:

```text
kafcacheql> help
KafCacheQL 0.5.0, connected to localhost:9092
Cache: ~/.kafcacheql/MkU3OEVBNTcwNTJENDM2Qk.db
Type help for commands, quit to leave.

Statements end with ';' at the end of a line. Quote names that contain '-' or '.'.

  SELECT ... ;                   Query topics as tables; fetches what the query needs first
  SHOW TABLES [<pattern>, ...];  Topics, with cached rows and bytes
  SHOW LAG [<pattern>, ...];     Cached offsets behind Kafka
  DESCRIBE "<table>";            A table's columns and types
  SYNC [<pattern>, ...];         Fetch everything new: cached topics, or names with * and ?
  DROP TABLE "<table>";          Remove a topic from the local cache; Kafka is unchanged

  help [<name>]                  This list, or a user command's usage and SQL
  /<name> [args]                 Run ~/.kafcacheql/commands/<name>.sql (no ';' needed)
  follow [<seconds>] <statement> Print new rows until Ctrl-C (pause >=0.1s; default 1s)
  mode [table|line|json]         Show or change how results print
  quit, exit                     Leave (or Ctrl-D)
  Ctrl-C                         Cancel the running statement
  TAB                            Complete keywords, topics, modes and user commands
  Up and down arrows             Earlier statements
  Ctrl-R                         Search earlier statements
  Ctrl-A, Ctrl-E                 Start, end of the line

User commands: ${n:int|table|string}, optional ${n:type=value}; quote arguments with spaces.
Docs: https://github.com/ifnesi/kafcacheql/blob/main/docs/cli.md
```

- One connection stays open for the whole session, so queries after the first reuse it and start faster.
- An error is printed and the prompt returns.
- Ctrl-C cancels the running statement, not the session.
- TAB completes statement keywords, topic names (quoted when they need it) and, after `mode`, the mode
  names. Press it twice to list every match. New topics show up within a minute.
- The line editor uses the same keys as bash. Besides those in the list: Ctrl-K and Ctrl-U delete to the end
  or start of the line, Alt-B and Alt-F move by word, and Ctrl-L clears the screen.
- History is kept in memory only, never written to a file, since queries can contain customer data.
- `mode` shows how results print, and `mode line` (or `table`, `json`) changes it for the rest of the
  session. The session starts in the mode given with `--mode`.
- `help`, `mode`, `quit` and `exit` are session commands, not SQL: a script or argument sends them to the
  driver, which refuses them.

## User commands

Save queries you run often as your own commands, then run them by name, with arguments:

```text
kafcacheql> help tail
/tail <table> [<int>=20]

-- Last records by partition offset
SELECT * FROM ${1:table} ORDER BY _offset DESC LIMIT ${2:int=20};

kafcacheql> /tail shop-orders 5
```

Each command is a SQL file in `~/.kafcacheql/commands/`, with typed placeholders the command line fills in
safely. Commands work in the session, as arguments (`kafcacheql "$URL" '/stats shop-orders'`) and in scripts,
need no `;`, and show up in `help` and TAB. The repository has five
[examples](../examples/commands/) to copy. See [User commands](commands.md) for the file format, arguments
and how much each command fetches.

## Follow new records

`follow [<seconds>] <statement>` reruns a SELECT, WITH ... SELECT or user command and prints only new
records, like `tail -f`. The interval is in seconds, decimals allowed (`follow 0.5`), at least 0.1 and 1 by
default, rounded to the nearest nanosecond: a full pause after the previous run finishes printing, even
when that run was slow. Runs never overlap. It works in the session, scripts and arguments, with the usual
SQL or command line endings;
`FOLLOW` works too. TAB after `follow ` offers SELECT, WITH and your commands.

```text
kafcacheql> follow /last shop-orders 5
```

Here `5` means five minutes. `/last` has a time bound and no LIMIT: `follow /last` misses nothing from
its window.

The result must contain exactly one `_partition` and one `_offset` column. In a join, select these from the
driving topic, such as `o._partition, o._offset`, rather than `SELECT *`. Follow remembers the highest offset
shown per partition, for that run only: after Ctrl-C, the next follow starts fresh, its first batch the
query's current result. Later changes to joined columns reprint nothing; prefer LEFT JOIN, since an inner
join can miss a record whose partner arrives after newer records have been shown.

Each batch prints oldest first, by `_timestamp` if selected, otherwise `_offset`, with ties by partition
then offset. For other queries, LIMIT n can miss records when more than n arrive between runs, and
`ORDER BY _offset DESC` can fill the limit with the busiest partition, hiding the others. Prefer a
time bound and allow for bursts. An unbounded query scans the whole cache each run. If every returned row
of a rerun is new and the query has a LIMIT, follow warns once to raise it, since more may have arrived.
Each distinct driver warning is also printed once per follow.

`table` prints its header once and keeps the first batch's widths; a wider value widens only its own row.
`line` and `json` print each new row as usual (`json` is one object per line). A run with no new rows
prints nothing in any mode:

```sh
kafcacheql --mode json "$URL" 'follow /last shop-orders' | jq .
```

Ctrl-C stops follow at once, during a query or its wait. In a session it returns the prompt without a
failure; outside a session it ends the program. A failed query ends follow with an error.

## Output

Results print as a table by default. Put `--mode` before the URL to choose another layout:

| Mode | Prints |
|---|---|
| `table` | Aligned columns under a header row (the default) |
| `line` | One `name: value` line per column, with a blank line between rows. Easier to read when rows are wide |
| `json` | One compact JSON object per row, on its own line, with no enclosing array |

NULL prints as `NULL` in `table` and `line`.

```sh
kafcacheql --mode line "$URL" 'SELECT _offset, _key, _value FROM "customers" LIMIT 2'
```

```text
_offset: 0
   _key: "c1"
 _value: {"name":"Ada","country":"UK"}

_offset: 1
   _key: "c2"
 _value: {"name":"Linus","country":"FI"}
```

```sh
kafcacheql --mode json "$URL" 'SELECT _offset, _key, _value FROM "customers" LIMIT 1'
```

```json
{"_offset":0,"_key":"c1","_value":{"name":"Ada","country":"UK"}}
```

Numbers stay numbers, and `_key`, `_value` and `_headers` are nested JSON, so the output can go straight to
tools such as `jq`. An empty result prints nothing; no blank lines separate JSON results. JSON has no
infinity, so an infinite number prints as the string `"Infinity"` (or `"-Infinity"`). Two columns with the same
name, as in `SELECT 1 AS a, 2 AS a`, both appear in the object and most readers keep only one: give them
distinct aliases.

0.4.x printed an array; `jq -s .` collects the new object lines into one.

`_headers` is a list of `{"key": ..., "value": ...}` objects, because Kafka headers keep their order and can
repeat a name ([Headers](sql.md#headers)). To read them as one object of names and values, let `jq` turn the
list into a map; a repeated name keeps its last value, a header stored as `base64` shows `null`, and a record
without headers gets `{}`:

```sh
kafcacheql --mode json ~/.kafcacheql/local.properties '/tail shop-customer-notes 3' \
  | jq '._headers |= ((map({(.key): .value}) | add) // {})'
```

Results go to standard output. Errors and warnings, such as an expired range or a `DROP TABLE` notice, go to
standard error with `ERROR:` or `WARN:` in front. The tool prints no log output.

On Java 25 and newer, Java itself adds four lines starting `WARNING: ... sun.misc.Unsafe` the first time a
query decodes Avro, JSON Schema or Protobuf. They come from the Guava library inside the driver, at the
version Confluent's libraries use, and are harmless.

Some errors you may see:

```text
kafcacheql> SELEC * FROM "orders";
ERROR: Unknown statement "SELEC": only SELECT, WITH ... SELECT, SHOW TABLES, SHOW LAG, DESCRIBE, DROP TABLE and SYNC are supported. Type help for the list.
kafcacheql> DESCRIBE shop-orders;
ERROR: SQL syntax error at line 1, column 14: unexpected token '-'. Quote names that contain '-' or '.', such as "my-topic".
kafcacheql> SYNC nope*;
ERROR: SYNC pattern matches no topic: nope*.
```

The exit status is 0 when every statement succeeded and 1 otherwise. Arguments and scripts stop at the first
failing statement; an interactive session carries on.

## Keep a cache warm

Run `SYNC` on a schedule so the cache is up to date before you query it, or before you go offline. A cron
entry that syncs the cached topics every 10 minutes:

```text
*/10 * * * * java -jar ~/.kafcacheql/kafcacheql-jdbc.jar 'jdbc:kafcacheql://localhost:9092?config.file=~/.kafcacheql/local.properties' 'SYNC'
```

What to sync:

| Statement | Syncs |
|---|---|
| `SYNC` | Every topic already in the cache (the ones you've queried before) that the navigator still lists |
| `SYNC orders, shop-*, *-events, orders-20??` | The named topics and patterns, cached or not |
| `SYNC *` | Every topic your editor's navigator lists, cached or not. Uncached topics are fetched in full, which can be a lot of data |

In a pattern, `*` matches any run of characters and `?` exactly one, anywhere in the name:

| Pattern | Matches, for example |
|---|---|
| `shop-*` | `shop-orders`, `shop-customers` |
| `*-events` | `delivery-events`, `shop-delivery-events` |
| `shop-*-events` | `shop-delivery-events` |
| `orders-20??` | `orders-2025`, `orders-2026`, but not `orders-202` |
| `?rders` | `orders`, `Orders` |

Matching is case-sensitive, as Kafka topic names are: `orders` doesn't match `Orders`. Patterns only match
topics the navigator lists, so a topic hidden by `topics.include` or `topics.exclude` is never synced. Topic
names need no quotes here, even with `-` or `.`. A pattern that matches no topic fails the statement before
anything is fetched, so a typo in a scheduled job shows up as an error.

The same patterns filter `SHOW TABLES` and `SHOW LAG`, for example `SHOW TABLES shop-order*;`. There, a
pattern that matches nothing just returns no rows.

A systemd timer works the same way.

- **Use the same settings file as your SQL editor.** While your editor has the cache open, a run whose
  settings shape the cache differently is refused; see [cache
  sharing](configuration.md#cache-lifecycle-and-sharing).
- **Runs never overlap.** If the previous run is still syncing, the next fails at once instead of fetching the
  same records again; it exits with 1 and the next scheduled run carries on.
- **Queries on cached records don't wait** for a running `SYNC`. A query that must fetch waits its turn, as
  behind any other sync.
- `SYNC` fetches everything new, with no cap. See [SYNC or SELECT](sql.md#sync-or-select).
- **Check that it keeps up** with `SHOW LAG`: a `lag` near 0 and a recent `newest_cached` after each run mean
  the schedule is often enough. See [SHOW LAG](sql.md#show-lag).
