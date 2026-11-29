"""Exercise the shipped CLI on a real controlling terminal, using only the Python stdlib."""
import errno
import fcntl
import json
import os
import pty
import re
import select
import signal
import struct
import subprocess
import tempfile
import sys
import termios
import time

java, tmpdir, jar, url, topic, version, bad_inputs_file, brokers, cache, syncdir, refresh_probe, *mode = sys.argv[1:]
command = [java, "-Xmx1g", "-Djava.io.tmpdir=" + tmpdir, "-Dkafcacheql.test.completion.refresh.ms=500", "-jar", jar, "--mode", "json", url]

class Session:
    def __init__(self, offline=False, stalled=False):
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.environ['TERM'] = 'xterm'
            if stalled:
                os.execv(java, command[:4] + ['--enable-native-access=ALL-UNNAMED', '-cp', jar, refresh_probe, url, syncdir])
            os.execv(java, command[:-1] + [url + "&offline=true"] if offline else command)
        fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack('HHHH', 40, 200, 0, 0))
        self.pending = ''
        try:
            greeting = self.read('kafcacheql> ')
            shown = '~' + cache[len(os.path.expanduser('~')):] if cache.startswith(os.path.expanduser('~') + os.sep) else cache
            connection = 'offline (cache only)' if offline else 'connected to ' + brokers
            self.banner = f'KafCacheQL {version}, {connection}\nCache: {shown}\nType help for commands, quit to leave.\n'
            assert greeting == self.banner, greeting
        except BaseException:
            self.close()
            raise

    def send(self, text):
        os.write(self.fd, text.encode())

    def read(self, expected, timeout=20):
        end = time.monotonic() + timeout
        while expected not in self.pending:
            remaining = end - time.monotonic()
            assert remaining > 0, (expected, self.pending)
            assert self.collect(remaining), ('timeout', expected, self.pending)
        before, self.pending = self.pending.split(expected, 1)
        return before

    def collect(self, timeout):
        if not select.select([self.fd], [], [], timeout)[0]: return False
        try:
            data = os.read(self.fd, 65536)
        except OSError as error:
            if error.errno == errno.EIO: data = b''
            else: raise
        assert data, ('terminal closed', self.pending)
        text = data.decode(errors='replace')
        print(text, end='', flush=True)
        # Strip terminal control sequences only for assertions; print the raw transcript above.
        self.pending += re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]|\x1b[=>]', '', text).replace('\r', '')
        return True

    def candidates(self, names):
        end = time.monotonic() + 20
        while not all(name in self.pending for name in names):
            remaining = end - time.monotonic()
            assert remaining > 0 and self.collect(remaining), (names, self.pending)
        while self.collect(.2): pass
        listing, self.pending = self.pending, ''
        return listing

    def finish(self, status):
        end = time.monotonic() + 10
        while time.monotonic() < end:
            pid, result = os.waitpid(self.pid, os.WNOHANG)
            if pid:
                self.pid = None
                assert os.waitstatus_to_exitcode(result) == status, result
                while True:
                    try:
                        data = os.read(self.fd, 65536)
                    except OSError as error:
                        if error.errno == errno.EIO: break
                        raise
                    if not data: break
                    print(data.decode(errors='replace'), end='', flush=True)
                os.close(self.fd)
                return
            time.sleep(.05)
        raise AssertionError('CLI did not exit')

    def close(self):
        if self.pid:
            os.kill(self.pid, signal.SIGKILL)
            os.waitpid(self.pid, 0)
            os.close(self.fd)

def piped():
    # Both directions use a real PTY; only one standard stream is redirected at a time.
    script = ('SELECT n FROM "' + topic + '";\nSELECT 2718 AS piped;\n').encode()
    expected = '[{"n":7}]\n[{"piped":2718}]\n'
    for input_pipe in [True, False]:
        master, slave = pty.openpty()
        with tempfile.TemporaryFile() as errors:
            process = subprocess.Popen(command,
                                       stdin=subprocess.PIPE if input_pipe else slave,
                                       stdout=slave if input_pipe else subprocess.PIPE,
                                       stderr=errors, start_new_session=True)
            os.close(slave)
            try:
                if input_pipe:
                    process.communicate(script, timeout=20)
                    output = b''
                    while True:
                        try:
                            data = os.read(master, 65536)
                        except OSError as error:
                            if error.errno == errno.EIO: break
                            raise
                        if not data: break
                        output += data
                else:
                    os.write(master, script + b'\x04')
                    output, _ = process.communicate(timeout=20)
                errors.seek(0)
                error = errors.read().decode()
                text = output.decode().replace('\r', '')
                print(text, end='', flush=True)
                assert process.returncode == 0, (process.returncode, error, text)
                assert text == expected, text  # No prompt, terminal escape codes or input echo.
                assert error == '', error
            finally:
                process.kill()
                process.wait()
                errors.seek(0)
                print(errors.read().decode(), end='', flush=True)
                os.close(master)
    print('PTY checks passed')

if mode == ['pipe']:
    piped()
    sys.exit(0)

def printing():
    # §14.1: Ctrl-C stops even rows already buffered by table mode, in every output mode.
    s = Session()
    try:
        for output_mode, shape in [(m, shape) for m in ['table', 'line', 'json']
                                   for shape in ['wide', 'rows']] + [('table', 'padding')]:
            s.send('mode ' + output_mode + '\n')
            s.read('kafcacheql> ')
            # The source is a real cached Kafka record; expanding it makes ~100 MB of output.
            # Let the PTY back up so this tests printing, not cancellation during SQLite evaluation.
            query = ('WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM x WHERE n<100000) '
                     + 'SELECT \'PRINTING-\' || printf(\'%01024d\', x.n) AS payload FROM "' + topic + '" CROSS JOIN x;')
            if shape != 'rows':
                # §14.1: even a single final 1-MiB cell (and table padding) is interruptible.
                query = 'SELECT \'WIDE-\' || printf(\'%01048576d\',1) AS payload FROM "' + topic + '";'
            s.send(query + '\n')
            s.read(';\n')
            s.read('payload' if shape == 'padding' else 'WIDE-' if shape == 'wide' else 'PRINTING-', timeout=30)
            s.pending = ''
            time.sleep(.2)
            started = time.monotonic()
            s.send('\x03')
            # Keep backpressure while the JVM's OS-signal handler starts. Count every queued byte
            # below, without racing handler startup by unblocking stdout at full pipe speed.
            time.sleep(.05)
            count = 0
            output = ''
            # 64 KiB allows the PTY's queued bytes, a Jackson buffer and one 1-KiB chunk already
            # being written. It cannot hide continued row printing (the remaining result is ~100 MB).
            while 'kafcacheql> ' not in output:
                remaining = 1.5 - (time.monotonic() - started)
                assert remaining > 0 and select.select([s.fd], [], [], remaining)[0], (output_mode, 'prompt delayed', count)
                data = os.read(s.fd, 65536)
                assert data, 'CLI closed while cancelling output'
                count += len(data)
                assert count <= 65536, (output_mode, 'kept printing after Ctrl-C', count)
                output += data.decode(errors='replace').replace('\r', '')
            elapsed = time.monotonic() - started
            assert 'ERROR: Query cancelled.' in output, (output_mode, output[-1000:])
            print(f'{output_mode}/{shape}: Ctrl-C prompt in {elapsed:.3f}s, {count} bytes after signal', flush=True)
            # Closing the cancelled result must leave the same connection usable.
            s.send('SELECT 42 AS alive;\n')
            followup = s.read('kafcacheql> ')
            expected = {'table': 'alive\n-----\n42   \n', 'line': 'alive: 42\n', 'json': '[{"alive":42}]\n'}
            assert followup == 'SELECT 42 AS alive;\n' + expected[output_mode], followup
        s.send('mode json\n')
        s.read('kafcacheql> ')
        s.send('SELECT 42 AS after_print_cancel;\n')
        s.read('[{"after_print_cancel":42}]'); s.read('kafcacheql> ')
        s.send('quit\n'); s.finish(1)
        print('PTY checks passed')
    finally:
        s.close()

if mode == ['printing']:
    printing()
    sys.exit(0)

s = None
try:
    s = Session()
    # §14.1 TAB: JLine completes keywords without regard to case, quoted topics, modes;
    # a second TAB lists ambiguous candidates, and a background refresh sees newly created topics.
    open(os.path.join(syncdir, 'completion-ready'), 'w').close()
    end = time.monotonic() + 10
    while not os.path.exists(os.path.join(syncdir, 'completion-created')):
        assert time.monotonic() < end, 'parent creates the later topic'
        time.sleep(.05)
    # §14.1: only statement starters at the first word, even with a matching shop-* topic.
    s.send('sho\t\t')
    listing = s.candidates(['SHOW TABLES', 'SHOW LAG'])
    assert 'shop-' + topic not in listing and 'SELECT' not in listing, listing
    s.send('\x03'); s.read('kafcacheql> ')
    s.send('show T\tno-match-*;\n')
    s.read('[]'); s.read('kafcacheql> ')
    # §14.1: after SHOW only TABLES and LAG, and after DESCRIBE only topics.
    s.send('show \t\t')
    listing = s.candidates(['TABLES', 'LAG'])
    assert 'SELECT' not in listing and 'shop-' + topic not in listing, listing
    s.send('\x03'); s.read('kafcacheql> ')
    s.send('show L\tno-match-*;\n')
    s.read('[]'); s.read('kafcacheql> ')
    s.send('DESCRIBE sh\t')
    listing = s.read('"shop-' + topic + '"')
    while s.collect(.2): pass
    listing += s.pending; s.pending = ''
    assert 'SHOW TABLES' not in listing and 'SELECT' not in listing, listing
    s.send('\x03'); s.read('kafcacheql> ')
    s.send('DROP \t')
    listing = s.read('TABLE ')
    while s.collect(.2): pass
    listing += s.pending; s.pending = ''
    assert 'WHERE' not in listing and topic not in listing, listing
    s.send('\x03'); s.read('kafcacheql> ')
    for prefix in ['DESCRIBE ', 'SELECT * FROM ', 'SELECT * FROM x JOIN ', 'SYNC ',
                   'DROP TABLE ', 'SHOW TABLES ', 'SYNC ' + topic + ',', 'SHOW TABLES ' + topic + ',',
                   'SYNC SHOW,', 'SHOW TABLES DROP,', 'SHOW LAG ']:
        s.send(prefix + '\t\t')
        listing = s.candidates([topic + '-north-a', topic + '-north-b'])
        assert 'WHERE' not in listing and 'HAVING' not in listing and 'ORDER BY' not in listing, listing
        if prefix == 'SHOW LAG ': assert 'BY PARTITION' in listing, listing
        if prefix == 'SYNC SHOW,': assert 'TABLES' not in listing, listing
        if prefix == 'SHOW TABLES DROP,': assert not re.search(r'\bTABLE\b', listing), listing
        # A fresh prompt also clears JLine's displayed list between identical candidate sets.
        s.send('\x03'); s.read('kafcacheql> ')
    s.send('sElEc\t2718 AS completion;\n')
    s.read('[{"completion":2718}]'); s.read('kafcacheql> ')
    s.send('SELECT count(*) AS n FROM ' + topic + '-s\t;\n')
    s.read('[{"n":0}]'); s.read('kafcacheql> ')
    # A continuation line is not the statement's first word: topic completion still applies.
    s.send('SELECT count(*) AS continued FROM\n')
    s.read('       ...> ')
    s.send(topic + '-s\t;\n')
    s.read('[{"continued":0}]'); s.read('kafcacheql> ')
    prefix = 'DESCRIBE ' + topic + '-n'
    s.send(prefix + '\t')
    s.read(prefix)
    while s.collect(.2): pass
    assert topic + '-north-a' not in s.pending and topic + '-north-b' not in s.pending, s.pending
    s.send('\t')
    s.candidates([topic + '-north-a', topic + '-north-b'])
    s.send('\x15mode \t')
    listing = s.candidates(['table', 'line', 'json'])
    assert 'SELECT' not in listing and 'DESCRIBE' not in listing, listing
    s.send('\x15mode j\t\n')
    s.read('Mode: json\n'); s.read('kafcacheql> ')
    # The test-only refresh interval is 500 ms; TAB itself must not trigger the refresh.
    time.sleep(1)
    s.send('SELECT count(*) AS refreshed FROM ' + topic + '-l\t;\n')
    s.read('[{"refreshed":0}]'); s.read('kafcacheql> ')
    # §14.1: mode is a session command only with an empty SQL buffer; here it is the SQL alias.
    s.send('SELECT 7 AS\n')
    assert s.read('       ...> ') == 'SELECT 7 AS\n'
    s.send('mode;\n')
    assert s.read('> ') == 'mode;\n[{"mode":7}]\nkafcacheql'
    # §14.1 Output modes: the option starts the session in JSON; commands never reach JDBC.
    for mode_command in ['mOdE;', 'mode']:
        s.send(mode_command + '\n')
        assert s.read('kafcacheql> ') == mode_command + '\nMode: json\n'
    s.send('MoDe LiNe;\n')
    assert s.read('kafcacheql> ') == 'MoDe LiNe;\nMode: line\n'
    query = 'SELECT n, NULL AS "absent" FROM "' + topic + '";'
    s.send(query + '\n')
    assert s.read('kafcacheql> ') == query + '\n     n: 7\nabsent: NULL\n'
    # §14.1: prompts separate results, so even a later line-mode result starts with its first row.
    s.send(query + '\n')
    assert s.read('kafcacheql> ') == query + '\n     n: 7\nabsent: NULL\n'
    # An empty result adds nothing and the next result still starts directly with its first row.
    empty_query = query[:-1] + ' LIMIT 0;'
    s.send(empty_query + '\n')
    assert s.read('kafcacheql> ') == empty_query + '\n'
    s.send(query + '\n')
    assert s.read('kafcacheql> ') == query + '\n     n: 7\nabsent: NULL\n'
    s.send('mode bogus\n')
    assert s.read('kafcacheql> ') == 'mode bogus\nERROR: Mode must be table, line or json.\n'
    s.send('mode;\n')
    assert s.read('kafcacheql> ') == 'mode;\nMode: line\n'
    s.send('mode json\n')
    assert s.read('kafcacheql> ') == 'mode json\nMode: json\n'
    # §14.1 Help: exact session help, with or without a semicolon, only at an empty SQL buffer.
    help_text = """Statements end with ';' at the end of a line. Quote names that contain '-' or '.'.

  SELECT ... ;                   Query topics as tables; fetches what the query needs first
  SHOW TABLES [<pattern>, ...];  Topics, with cached rows and bytes
  SHOW LAG [<pattern>, ...];     Cached offsets behind Kafka
  DESCRIBE "<table>";            A table's columns and types
  SYNC [<pattern>, ...];         Fetch everything new: cached topics, or names with * and ?
  DROP TABLE "<table>";          Remove a topic from the local cache; Kafka is unchanged

  help                           This list (no ';' needed)
  mode [table|line|json]         Show or change how results print
  quit, exit                     Leave (or Ctrl-D)
  Ctrl-C                         Cancel the running statement
  TAB                            Complete keywords, topics and modes
  Up and down arrows             Earlier statements
  Ctrl-R                         Search earlier statements
  Ctrl-A, Ctrl-E                 Start, end of the line

Docs: https://github.com/ifnesi/kafcacheql/blob/main/docs/cli.md
"""
    for help_command in ['help', 'help;']:
        s.send(help_command + '\n')
        output = s.read('kafcacheql> ')
        assert output == help_command + '\n' + s.banner + '\n' + help_text, output
    # Every rejected input gets the driver's exact message; only unknown statements add session help.
    with open(bad_inputs_file) as inputs:
        bad_inputs = json.load(inputs)
    for bad in bad_inputs:
        sql = bad['sql']
        s.send(sql + ('' if sql.endswith(';') else ';') + '\n')
        s.read('ERROR: ')
        message = bad['message']
        if message.startswith('Unknown statement '): message += ' Type help for the list.'
        output = s.read('kafcacheql> ')
        assert output == message + '\n', (sql, output)
    s.send('SELECT\n')
    s.read('       ...> ')
    s.send('help;\n')
    s.read('ERROR: '); s.read('help'); s.read('kafcacheql> ')
    # JLine owns cursor movement: insert a prefix at Ctrl-A, then append at Ctrl-E.
    s.send('SELECT 27')
    s.read('SELECT 27')
    s.send('\x01/* start */ \x0518 AS edited;\n')
    s.read('[{"edited":2718}]'); s.read('kafcacheql> ')
    s.send('SELECT n FROM "' + topic + '";\n')
    s.read('[{"n":7}]'); s.read('kafcacheql> ')
    s.send('SELECT missing FROM "' + topic + '";\n')
    s.read('ERROR: '); s.read('missing'); s.read('kafcacheql> ')
    # The echoed line is seen before sending Ctrl-C; a recursive billion-row aggregate cannot finish first.
    s.send('WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM x WHERE n<1000000000) SELECT sum(n) FROM x;\n')
    s.read('FROM x;')
    time.sleep(.5)
    s.send('\x03')
    s.read('cancel', timeout=10); s.read('kafcacheql> ')
    s.send('SELECT 314159 AS history;\n')
    s.read('[{"history":314159}]'); s.read('kafcacheql> ')
    # xterm is in application-cursor mode (JLine sent CSI ?1h): Up is SS3 A.
    s.send('\x1bOA\n')
    s.read('[{"history":314159}]'); s.read('kafcacheql> ')
    s.send('exit;\n'); s.finish(1)  # A prior statement failed, even though the session continued.
    for ending in ['quit', 'quit;', 'exit', 'exit;', 'qu\t', '\x04']:
        s = Session()
        # A new session has no previous session's history.
        s.send('\x1bOA' + 'SELECT 2718 AS fresh;\n')
        s.read('[{"fresh":2718}]'); s.read('kafcacheql> ')
        s.send(ending + ('\n' if ending != '\x04' else ''))
        s.finish(0)
    s = Session(offline=True)
    s.send('SELECT count(*) AS offline_completed FROM ' + topic + '-s\t;\n')
    s.read('[{"offline_completed":0}]'); s.read('kafcacheql> ')
    s.send('SELECT n FROM "' + topic + '";\n')
    s.read('[{"n":7}]'); s.read('kafcacheql> ')
    s.send('quit\n'); s.finish(0)
    # §14.1: a stalled background refresh cannot hold up a statement or its Ctrl-C cancellation.
    s = Session(stalled=True)
    open(os.path.join(syncdir, 'stall-refresh'), 'w').close()
    end = time.monotonic() + 10
    while not os.path.exists(os.path.join(syncdir, 'refresh-stalled')):
        assert time.monotonic() < end, 'background topic-list reply is stalled'
        time.sleep(.02)
    s.send('sElEc\t7 AS refresh_alive;\n')
    s.read('[{"refresh_alive":7}]', timeout=3); s.read('kafcacheql> ')
    s.send('SYNC ' + topic + ';\n')
    s.read(topic + ';')
    end = time.monotonic() + 3
    while not os.path.exists(os.path.join(syncdir, 'sync-stalled')) and time.monotonic() < end:
        time.sleep(.02)
    s.send('\x03')
    s.read('cancel', timeout=3); s.read('kafcacheql> ', timeout=3)
    assert os.path.exists(os.path.join(syncdir, 'sync-stalled')), 'SYNC reached its own cancellable lookup'
    assert not os.path.exists(os.path.join(syncdir, 'release-refresh')), 'prompt returns before Kafka answers'
    open(os.path.join(syncdir, 'release-refresh'), 'w').close()
    s.send('SELECT 42 AS after_cancel;\n')
    s.read('[{"after_cancel":42}]'); s.read('kafcacheql> ')
    s.send('quit\n'); s.finish(1)
    print('PTY checks passed')
finally:
    if s: s.close()
