# User commands

User commands are your own SQL shortcuts for the [command line](cli.md). Save a query once, with typed
placeholders, and run it by name:

```text
kafcacheql> /tail shop-orders 5
```

Each command is one file in `~/.kafcacheql/commands/`. The command line fills in the arguments and sends the
resulting SQL to the driver, exactly as if you had typed it. Nothing else changes: the same cache, settings
and [query rules](sql.md#what-a-query-reads) apply.

`follow /last <topic>` [follows new records](cli.md#follow-new-records): with its time bound and no `LIMIT`, it
shows every new record. `follow /tail` can miss records: it orders by offset under a `LIMIT`, so a busy
partition can fill the limit and hide the others.

## Get started

The repository has five example commands. Copy them into your home folder:

```sh
mkdir -p ~/.kafcacheql/commands
cp examples/commands/*.sql ~/.kafcacheql/commands/
```

| Command | What it shows |
|---|---|
| `/tail <table> [<int>=20]` | The records with the highest offsets, newest first |
| `/last <table> [<int>=15]` | Every record from the last 15 minutes (or the given number), newest first |
| `/findkey <table> <string> [<int>=20]` | Records whose key is the given string (not a number or boolean key) |
| `/errors <table> [<int>=20]` | Records that failed to decode or transform |
| `/stats <table>` | Record count and first and last offset per partition |

Then, in a session:

```text
kafcacheql> help tail
/tail <table> [<int>=20]

-- Last records by partition offset
SELECT * FROM ${1:table} ORDER BY _offset DESC LIMIT ${2:int=20};

kafcacheql> /tail shop-orders 5
```

## Write a command

A command is a UTF-8 file named `<name>.sql`; you run it as `/<name>`. Names use lowercase letters, digits,
`_` and `-`, and start with a letter or digit. Other files in the folder are ignored.

```sql
-- Orders in a given status
SELECT order_id, customer_id, status FROM ${1:table}
WHERE status = ${2:string}
ORDER BY _offset DESC LIMIT ${3:int=10};
```

Saved as `~/.kafcacheql/commands/status.sql`, it runs as `/status shop-orders paid` or
`/status shop-orders paid 50`.

- **One statement per file.** A trailing `;` is optional. More than one statement is an error, as anywhere.
- **The description** is the file's first `--` comment line. `help` and TAB show it.
- **Changes work at once.** The file is read each time the command runs, so you never restart the session.

### Placeholders

Placeholders are numbered from 1, in the order the arguments are typed, and each has a type:

| Placeholder | Accepts | Written into the SQL as |
|---|---|---|
| `${n:int}` | A whole number (64-bit, may be negative) | The number, normalised: `+5` and `007` become `5` and `7` |
| `${n:table}` | A topic name, bare or already quoted | A quoted name: `shop-orders` becomes `"shop-orders"` |
| `${n:string}` | Any text | A SQL string, with `'` doubled: `O'Brien` becomes `'O''Brien'` |

In SQLite a negative `LIMIT` means no limit, so `/tail shop-orders -1` returns every row the topic's window
holds and gets no tail fetch: with the default window, on a cold cache, that is the whole topic. Check the
numbers your own commands accept.

Your argument is always written as a value or a quoted name, never as raw SQL, so an argument can't change
the shape of the query, as long as each placeholder sits in the SQL itself, not inside quotes or a comment.

- The numbers run from 1 with no gaps. The same number may appear more than once, with the same type.
- Every `${n:…}` in the file is replaced, including inside comments and string literals.
- Keep placeholders outside quotes and comments: a filled `string` or `table` brings its own quotes, which
  mean nothing there, so `'%${1:string}%'` breaks the SQL. Build a pattern with `||` instead: `WHERE status LIKE '%' || ${1:string} || '%'`.
- Any other `${` is an error too: an unfinished or nested placeholder, or a default holding `{` or `}`.
- A file that breaks these rules is an error naming the file, and nothing runs.

### Optional arguments

`${n:type=value}` gives a default, which makes the argument optional. `LIMIT ${2:int=20}` returns 20 rows
unless you pass another number.

- Only trailing arguments can be optional: once one placeholder has a default, every higher number needs
  one too.
- The default is checked against its type when the file is read.
- If a number appears more than once, give its default in one place only.

The usage line shows optional arguments in brackets with their default: `/tail <table> [<int>=20]`.

## Run a command

**Arguments** are separated by spaces. Wrap one in single or double quotes to keep its spaces, and double
that quote inside: `/findkey shop-customers 'O''Brien'` or `/findkey shop-customers "big customer"`. Too few or too many arguments, or one of the wrong type,
prints the usage, and nothing runs.

**In a session**, type the command at the prompt. No `;` is needed: a line that starts with `/` is a command
(only a `/*` comment starts SQL that way), and it ends at the end of the line. Names are case-sensitive,
like the file names: `/STATS` or `//stats` is an error saying what a command looks like. A `;` at the end is ignored, so
`/stats shop-orders;` works too; quote an argument that really ends in `;`: `'abc;'`. A line starting with a `/*`
comment is still SQL.

**As an argument**, quote the whole command, so the shell passes it as one argument:

```sh
kafcacheql "$URL" '/stats shop-orders'
kafcacheql --mode json "$URL" '/errors shop-orders 100' | jq '._decode_error'
```

`json` prints one object per row, so `jq` reads its fields directly.

**In a script** on standard input, a command line works the same way between statements:

```sh
kafcacheql "$URL" <<'EOF'
SYNC "shop-orders";
/stats shop-orders
EOF
```

A failed command counts as a failed statement, so the exit status is 1. In a script, the run stops there.

## Help and TAB

- `help` ends with a list of your commands, one line each with its description. A file with an error is
  listed with that error, and the others still show.
- `help <name>` or `help /<name>` prints the usage line, then the file as written, so you can see what will
  run.
- TAB after `/` lists your commands with their descriptions. TAB after `help ` completes command names.
  At a `table` argument, TAB completes topic names. Files with errors are left out.

## How much a command fetches

A command is ordinary SQL, so it fetches what the same query would ([What a query reads](sql.md#what-a-query-reads)):

- `/tail` is a [tail query](sql.md#read-the-tail), `ORDER BY _offset DESC LIMIT n` with nothing else in
  `WHERE` and a positive `n`. On a cold cache it fetches only the last `n` records of each partition.
- `/last` has a `_timestamp` condition, `_timestamp >= unixepoch('now') * 1000 - ${2:int=15} * 60000`, and no
  `LIMIT`, so on a cold cache it fetches only the last 15 minutes (or the minutes you give: `/last shop-orders 60`)
  and shows every record in them.
- `/errors` and `/findkey` order by `_timestamp` or filter rows, so they get no tail fetch. Without
  an `_offset` or `_timestamp` condition, the topic's window applies, which by default is everything Kafka
  still holds ([Window details](sql.md#window-details)). `LIMIT` limits the rows shown, not what is fetched.
  On a large topic, warm the cache first with `SYNC`, or add a bound to your own commands.
- On a compacted topic, every command, `/tail` included, reads the topic's full current state and sees the
  latest value of each key, not the history ([What a query reads](sql.md#what-a-query-reads)).
