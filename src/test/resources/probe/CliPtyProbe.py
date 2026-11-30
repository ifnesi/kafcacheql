"""Exercise the shipped CLI on a real controlling terminal, using only the Python stdlib.

PLAN §14.1 Output modes: JSON is one compact object per row, no enclosing array or blank lines;
an empty result prints nothing. These are the JSON expectations throughout this probe.
"""
import errno
import fcntl
import json
import os
import pty
import re
import select
import shlex
import signal
import struct
import subprocess
import tempfile
import sys
import termios
import time

java, tmpdir, jar, url, topic, version, bad_inputs_file, brokers, cache, syncdir, refresh_probe, *mode = sys.argv[1:]
command = [java, "-Xmx1g", "-Djava.io.tmpdir=" + tmpdir, "-Dkafcacheql.test.completion.refresh.ms=500",
           '-Duser.home=' + syncdir, "-jar", jar, "--mode", "json", url]

class Session:
    def __init__(self, offline=False, stalled=False, shell=False):
        self.pid, self.fd = pty.fork()
        if self.pid == 0:
            os.environ['TERM'] = 'xterm'
            if shell:
                os.environ['PS1'] = 'test-shell> '
                os.execvp('bash', ['bash', '--noprofile', '--norc', '-i'])
            if stalled:
                os.execv(java, command[:command.index('-jar')] + ['--enable-native-access=ALL-UNNAMED', '-cp', jar, refresh_probe, url, syncdir])
            os.execv(java, command[:-1] + [url + "&offline=true"] if offline else command)
        fcntl.ioctl(self.fd, termios.TIOCSWINSZ, struct.pack('HHHH', 40, 200, 0, 0))
        self.pending = ''
        try:
            if shell:
                self.read('test-shell> ')
                return
            greeting = self.read('kafcacheql> ')
            home = syncdir
            shown = '~' + cache[len(home):] if cache.startswith(home + os.sep) else cache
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
    expected = '{"n":7}\n{"piped":2718}\n'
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

if mode == ['settings-file']:
    # §14.1 Running it: kafcacheql ~/.kafcacheql/local.properties opens a session.
    command[-1] = '~/client.properties'
    s = Session()
    try:
        s.send('SELECT n FROM "' + topic + '";\n')
        result = s.read('kafcacheql> ')
        assert '{"n":7}\n' in result and 'ERROR:' not in result, result
        s.send('quit\n')
        s.finish(0)
        print('PTY checks passed')
    finally:
        s.close()
    sys.exit(0)

if mode == ['queued-paste']:
    s = Session()
    try:
        s.send('/slow\n'); s.read('/slow\n')
        s.send('\x1b[200~/echo one\n/echo two\x1b[201~\n\x03')
        s.read('ERROR: Query cancelled.'); s.read('kafcacheql> ')
        result = s.read('kafcacheql> ')
        assert result.count('{"value":"one"}\n') == 1, result
        assert result.count('{"value":"two"}\n') == 1, result
        assert 'ERROR:' not in result and '201~' not in result, result
        s.send('SELECT 42 AS alive;\n')
        result = s.read('kafcacheql> ')
        assert '{"alive":42}\n' in result and 'ERROR:' not in result, result
        s.send('quit\n'); s.finish(1)
        print('PTY checks passed')
    finally:
        s.close()
    sys.exit(0)

if mode == ['suspend']:
    s = Session(shell=True)
    try:
        s.send(shlex.join(command) + '\n'); s.read('kafcacheql> ')
        s.send('/slow\n'); s.read('/slow\n')
        s.send('\x1a')
        stopped = s.read('test-shell> ', timeout=3)
        assert 'Stopped' in stopped, stopped
        s.send('fg\n'); s.read('java')
        s.send('\x03'); s.read('kafcacheql> ', timeout=3)
        s.send('SELECT 42 AS alive;\n')
        assert '{"alive":42}\n' in s.read('kafcacheql> ')
        s.send('quit\n'); s.read('test-shell> ')
        s.send('exit\n'); s.finish(1)
        print('PTY checks passed')
    finally:
        s.close()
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
            expected = {'table': 'alive\n-----\n42   \n', 'line': 'alive: 42\n', 'json': '{"alive":42}\n'}
            assert followup == 'SELECT 42 AS alive;\n' + expected[output_mode], followup
        s.send('mode json\n')
        s.read('kafcacheql> ')
        s.send('SELECT 42 AS after_print_cancel;\n')
        s.read('{"after_print_cancel":42}\n'); s.read('kafcacheql> ')
        s.send('quit\n'); s.finish(1)
        print('PTY checks passed')
    finally:
        s.close()

if mode == ['printing']:
    printing()
    sys.exit(0)

# PLAN §14.1 follow: the same command/SQL line rules, printer and acceptance-to-cancel handoff.
if mode and mode[0].startswith('follow-'):
    s = Session()
    try:
        if mode == ['follow-queued-cancel']:
            slow = ('WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) '
                    + 'SELECT sum(n) AS total FROM t;')
            for index, statement in enumerate(['follow /last "' + topic + '"', '/slow', slow]):
                if index == 1:
                    s.send('quit\n'); s.finish(0)  # Follow-only cancellation must preserve success.
                    s = Session()
                for same_write in [True, False]:
                    for repeats in [1, 2]:
                        # Keep typed-ahead input, including UTF-8 and an editing key, unchanged.
                        ahead = 'SELECT \'café界🙂\' AS kept;X\x7f'
                        if same_write:
                            s.send(statement + '\n' + '\x03' * repeats + ahead)
                        else:
                            s.send(statement + '\n')
                            s.send('\x03' * repeats + ahead)  # No wait for the acceptance echo.
                        stopped = s.read('kafcacheql> ', timeout=3)
                        assert ('ERROR:' not in stopped) if statement.startswith('follow') else ('Query cancelled.' in stopped), stopped
                        s.send('\n'); s.read('{"kept":"café界🙂"}\n'); s.read('kafcacheql> ')
                        s.send('SELECT 9 AS alive;\n'); s.read('{"alive":9}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(1)  # Ordinary cancelled SQL remains a failed statement, as before.
        elif mode == ['follow-session']:
            s.send('help\n')
            assert 'follow [<seconds>] <statement>' in s.read('kafcacheql> ')
            s.send('follow \t\t')
            listing = s.candidates(['SELECT', 'WITH', '/tail'])
            assert 'SHOW TABLES' not in listing and 'mode' not in listing, listing
            s.send('\x03'); s.read('kafcacheql> ')
            s.send('mode table\n'); s.read('kafcacheql> ')
            s.send('follow /tail ' + topic + ' 5\n')
            first = s.read('0          | 7 | 0      \n')
            with open(os.path.join(syncdir, 'follow-first'), 'w') as ready: ready.write('')
            later = s.read('0          | 8 | 2      \n')
            assert '0          | 123456 | 1      \n' in later, later
            s.send('\x03')
            stopped = s.read('kafcacheql> ', timeout=3)
            assert (first + later + stopped).count('_partition | n | _offset\n') == 1, first + later + stopped
            assert 'ERROR:' not in stopped, stopped
            # A long wait proves Ctrl-C wakes it, rather than waiting for the next rerun.
            for seconds in ['30', '1e3']:
                s.send('FOLLOW ' + seconds + ' /tail ' + topic + ';\n')
                s.read('0          | 7      | 0      \n')  # This new follow's first batch includes the wider value.
                s.send('\x03'); assert 'ERROR:' not in s.read('kafcacheql> ', timeout=3)
            s.send('mode json\n'); s.read('kafcacheql> ')
            # SQL keeps its multiline boundary, and ordering falls back to offsets without _timestamp.
            s.send('follow SELECT _partition, _offset, n\n'); s.read('       ...> ')
            s.send('FROM "' + topic + '" ORDER BY _offset DESC;\n')
            s.read('{"_partition":0,"_offset":0,"n":7}\n{"_partition":0,"_offset":1,"n":123456}\n{"_partition":0,"_offset":2,"n":8}\n')
            s.send('\x03'); assert 'ERROR:' not in s.read('kafcacheql> ', timeout=3)
            # Physical pasted lines before follow are ordinary statements too.
            block = 'SELECT 11 AS before;\nSELECT 12 AS also_before;\nfollow /tail ' + topic + ';'
            s.send('\x1b[200~' + block + '\x1b[201~\n')
            s.read('{"before":11}\n'); s.read('{"also_before":12}\n'); s.read('"_offset":2}\n')
            s.send('\x03'); assert 'ERROR:' not in s.read('kafcacheql> ', timeout=3)
            query = ('WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) '
                     + 'SELECT 0 AS _partition, 0 AS _offset, sum(n) AS total FROM t;')
            for line, echo in [('follow /slow', 'follow /slow\n'), ('follow ' + query, 'FROM t;\n')]:
                s.send(line + '\n'); s.read(echo); s.send('\x03')  # No delay after acceptance.
                assert 'ERROR:' not in s.read('kafcacheql> ', timeout=3)
                s.send('SELECT 9 AS alive;\n'); s.read('{"alive":9}\n'); s.read('kafcacheql> ')
            s.send('mode line\n'); s.read('kafcacheql> ')
            s.send('follow /tail ' + topic + ' 1;\n')
            s.read('_partition: 0\n         n: 8\n   _offset: 2\n')
            s.send('\x03'); assert 'ERROR:' not in s.read('kafcacheql> ', timeout=3)
            s.send('quit\n'); s.finish(0)  # Stopping follow never turns a successful session into failure.
        elif mode == ['follow-invalid']:
            for invalid in ['follow', 'follow;', 'follow ;', 'follow 0.05', 'follow 0', 'follow -1', 'follow x']:
                s.send(invalid + '\n')
                output = s.read('kafcacheql> ')
                assert 'ERROR:' in output and 'Usage: follow [<seconds>] <statement>' in output, output
                assert '       ...> ' not in output, output
            # Within open SQL, follow remains SQL text and must not start another operation.
            s.send('SELECT 4\n'); s.read('       ...> ')
            s.send('follow /tail ' + topic + ';\n')
            assert 'ERROR:' in s.read('kafcacheql> ')
            s.send('SELECT 9 AS alive;\n'); s.read('{"alive":9}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(1)
        else:
            raise AssertionError(mode)
        print('PTY checks passed')
    finally:
        s.close()
    sys.exit(0)

# PLAN §14.1 User commands: each mode is one independently run terminal behaviour.
if mode and mode[0].startswith('commands-'):
    s = Session()
    try:
        if mode == ['commands-session']:
            s.send('/read ' + topic + '\n')
            s.read('{"n":7}\n'); s.read('kafcacheql> ')
            s.send('/unknown\n')
            output = s.read('kafcacheql> ')
            assert 'ERROR: ' in output and output.endswith('Type help for the list.\n'), output
            # A slash within open SQL belongs to SQL (division), not a user command.
            s.send('SELECT 14\n'); s.read('       ...> ')
            s.send('/ 2 AS divided;\n'); s.read('{"divided":7}\n'); s.read('kafcacheql> ')
            s.send('/read ' + topic + '\n'); s.read('{"n":7}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(1)
        elif mode == ['commands-invalid']:
            for invalid in ['/', '/ x', '//x', '/STATS']:
                s.send(invalid + '\n')
                output = s.read('kafcacheql> ')
                assert '       ...> ' not in output, output
                assert output == (invalid + '\nERROR: Invalid command "' + invalid
                                  + '": a command is / followed by its name (lowercase letters, digits, _ and -). '
                                  + 'Type help for the list.\n'), output
                s.send('/stats ' + topic + '\n')
                s.read('{"n":7}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(1)
        elif mode == ['commands-shared-split']:
            for argument, value in [("O'Brien", "O'Brien"), ('a"b', 'a"b'), ("'O''Brien space'", "O'Brien space"),
                                    ('"big ""customer"""', 'big "customer"')]:
                s.send('/two ' + argument + ' \t')
                s.read('"' + topic + '"')
                s.send('\n')
                s.read(json.dumps({'text': value, 'n': 7}, separators=(',', ':')) + '\n')
                s.read('kafcacheql> ')
            # An unclosed quote still denotes the current argument, even after spaces.
            s.send("/two 'open value \t\t")
            s.read("/two 'open value ")
            while s.collect(.2): pass
            assert topic not in s.pending, s.pending
            s.pending = ''
            s.send('\x03'); s.read('kafcacheql> ')
            # Complete an unfinished quoted table argument; JLine must replace that argument only.
            s.send("/two O'Brien '" + topic[:-1] + '\t')
            s.read('"' + topic + '"')
            s.send('\n'); s.read('{"text":"O\'Brien","n":7}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-unicode-space']:
            s.send('/two\u2003O\u2003\t')
            s.read('"' + topic + '"')
            s.send('\n'); s.read('{"text":"O","n":7}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-malformed-placeholder']:
            s.send('help broken\n')
            output = s.read('kafcacheql> ')
            assert 'ERROR: ' in output and 'broken.sql' in output, output
            s.send('quit\n'); s.finish(1)
        elif mode == ['commands-broken-list']:
            s.send('help\n')
            output = s.read('kafcacheql> ')
            listing = output.split('User commands (~/.kafcacheql/commands):\n', 1)[1].splitlines()
            assert len(listing) == 3, listing
            assert listing[0] == '  /a       One', listing
            assert listing[1].startswith('  /broken  ' + os.path.join(syncdir, '.kafcacheql/commands/broken.sql') + ': '), listing
            assert 'without gaps' in listing[1], listing
            assert listing[2] == '  /read    Read records', listing
            assert 'ERROR: ' not in output, output
            for prefix in ['/', 'help ']:
                s.send(prefix + '\t\t')
                completion = s.candidates(['/read' if prefix == '/' else 'read', 'One', 'Read records'])
                assert 'broken' not in completion, completion
                s.send('\x03'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-help']:
            s.send('help\n')
            output = s.read('kafcacheql> ')
            assert output.endswith('  /read  Read records\n'), output
            assert 'UPPER' not in output and 'ignored' not in output, output
            for name in ['read', '/read']:
                s.send('help ' + name + '\n')
                output = s.read('kafcacheql> ')
                assert output == ('help ' + name + '\n/read <table>\n\n'
                                  '-- Read records\nSELECT n FROM ${1:table};\n'), output
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-slash-tab']:
            s.send('/\t\t')
            listing = s.candidates(['/read', '/count', 'Read records', 'Count records'])
            assert 'SELECT' not in listing, listing
            s.send('\x03'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-help-tab']:
            s.send('help \t\n')
            output = s.read('kafcacheql> ')
            assert '/read <table>\n\n-- Read records\nSELECT n FROM ${1:table};\n' in output, output
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-table-tab']:
            for prefix, suffix in [('', ''), ('"' + topic[:-1], ''), ('"' + topic[:-1], ';')]:
                s.send('/read 1 ' + prefix + suffix + ('\x02' if suffix else '') + '\t')
                if not suffix: s.read('"' + topic + '"')
                s.send('\n'); s.read('{"n":7}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-tab-after-terminator']:
            for line in ['/stats ;', '/stats ' + topic[:-1] + ';']:
                # The cursor stays after the terminator, as it does when typing normally.
                s.send(line + '\t\n')
                output = s.read('kafcacheql> ')
                assert output.endswith('{"n":7}\n') and 'ERROR:' not in output, output
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-paste-lines']:
            blocks = ['/stats ' + topic + '\n/tail ' + topic + ' 1',
                      '/stats ' + topic + ';\n/tail ' + topic + ' 1;',
                      'SELECT 1 AS value;\n/echo two']
            for block in blocks:
                s.send('\x1b[200~' + block + '\x1b[201~\n')
                output = s.read('kafcacheql> ')
                assert 'ERROR:' not in output, output
                if block.startswith('/stats'):
                    assert '"records":1' in output and '"_offset":0' in output and '"n":7' in output, output
                else:
                    assert '{"value":1}\n{"value":"two"}\n' in output, output
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-immediate-cancel']:
            query = ('WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n<1000000000) '
                     + 'SELECT sum(n) AS total FROM t;')
            for line, echo_end in [('/slow', '/slow\n'), (query, 'FROM t;\n')]:
                s.send(line + '\n')
                s.read(echo_end)
                s.send('\x03')  # No delay: cancellation starts as soon as the accepted line is echoed.
                output = s.read('kafcacheql> ', timeout=3)
                assert 'ERROR: Query cancelled.' in output, output
                s.send('SELECT n AS alive FROM "' + topic + '";\n')
                s.read('{"alive":7}\n'); s.read('kafcacheql> ')
            s.send('quit\n'); s.finish(1)
        elif mode == ['commands-semicolons']:
            with open(os.path.join(syncdir, 'command-lines.json')) as file:
                invocations = json.load(file)
            for i, invocation in enumerate(invocations):
                s.send(invocation + '\n')
                output = s.read('kafcacheql> ')
                # PLAN §14.1 Output modes: one compact JSON object per row, no enclosing array.
                # JLine may render the echoed Unicode whitespace differently.
                rows = [json.loads(line) for line in output.splitlines() if line.startswith('{')]
                if i < 3:
                    assert rows == [{'_partition': 0, 'records': 21, 'first_offset': 0, 'last_offset': 20}], rows
                elif i < 5:
                    assert [row['_offset'] for row in rows] == list(range(20, 0 if i == 3 else 10, -1)), rows
                else:
                    assert rows == [{'text': 'abc;'}], rows
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-default-help']:
            s.send('help default\n')
            output = s.read('kafcacheql> ')
            assert ('/default [<table>=' + topic + "] [<int>=20] [<string>=O'Brien space]\n\n") in output, output
            s.send('quit\n'); s.finish(0)
        elif mode == ['commands-reload']:
            s.send('/read ' + topic + '\n'); s.read('{"n":7}\n'); s.read('kafcacheql> ')
            folder = os.path.join(syncdir, '.kafcacheql', 'commands')
            with open(os.path.join(folder, 'read.sql'), 'w') as file:
                file.write('-- Changed\nSELECT n + 1 AS changed FROM ${1:table};\n')
            s.send('/read ' + topic + '\n'); s.read('{"changed":8}\n'); s.read('kafcacheql> ')
            with open(os.path.join(folder, 'new.sql'), 'w') as file:
                file.write('-- New command\nSELECT 9 AS added;\n')
            s.send('/new\n'); s.read('{"added":9}\n'); s.read('kafcacheql> ')
            s.send('help /read\n')
            output = s.read('kafcacheql> ')
            assert '-- Changed\nSELECT n + 1 AS changed FROM ${1:table};\n' in output, output
            s.send('quit\n'); s.finish(0)
        else:
            raise AssertionError(mode)
        print('PTY checks passed')
    finally:
        s.close()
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
    output = s.read('kafcacheql> ')
    assert len(output.splitlines()) == 1 and output.rstrip().endswith('no-match-*;'), output
    # §14.1: after SHOW only TABLES and LAG, and after DESCRIBE only topics.
    s.send('show \t\t')
    listing = s.candidates(['TABLES', 'LAG'])
    assert 'SELECT' not in listing and 'shop-' + topic not in listing, listing
    s.send('\x03'); s.read('kafcacheql> ')
    s.send('show L\tno-match-*;\n')
    output = s.read('kafcacheql> ')
    assert len(output.splitlines()) == 1 and output.rstrip().endswith('no-match-*;'), output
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
    s.read('{"completion":2718}\n'); s.read('kafcacheql> ')
    s.send('SELECT count(*) AS n FROM ' + topic + '-s\t;\n')
    s.read('{"n":0}\n'); s.read('kafcacheql> ')
    # A continuation line is not the statement's first word: topic completion still applies.
    s.send('SELECT count(*) AS continued FROM\n')
    s.read('       ...> ')
    s.send(topic + '-s\t;\n')
    s.read('{"continued":0}\n'); s.read('kafcacheql> ')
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
    s.read('{"refreshed":0}\n'); s.read('kafcacheql> ')
    # §14.1: mode is a session command only with an empty SQL buffer; here it is the SQL alias.
    s.send('SELECT 7 AS\n')
    assert s.read('       ...> ') == 'SELECT 7 AS\n'
    s.send('mode;\n')
    assert s.read('> ') == 'mode;\n{"mode":7}\nkafcacheql'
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
"""
    # PLAN §14.1: help/mode/quit accept a terminator with spaces before it too.
    for help_command in ['help', 'help;', 'help ;']:
        s.send(help_command + '\n')
        output = s.read('kafcacheql> ')
        assert output == help_command + '\n' + s.banner + '\n' + help_text, output
    s.send('mode ;\n')
    assert s.read('kafcacheql> ') == 'mode ;\nMode: json\n'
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
    s.read('{"edited":2718}\n'); s.read('kafcacheql> ')
    s.send('SELECT n FROM "' + topic + '";\n')
    s.read('{"n":7}\n'); s.read('kafcacheql> ')
    s.send('SELECT missing FROM "' + topic + '";\n')
    s.read('ERROR: '); s.read('missing'); s.read('kafcacheql> ')
    # The echoed line is seen before sending Ctrl-C; a recursive billion-row aggregate cannot finish first.
    s.send('WITH RECURSIVE x(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM x WHERE n<1000000000) SELECT sum(n) FROM x;\n')
    s.read('FROM x;')
    time.sleep(.5)
    s.send('\x03')
    s.read('cancel', timeout=10); s.read('kafcacheql> ')
    s.send('SELECT 314159 AS history;\n')
    s.read('{"history":314159}\n'); s.read('kafcacheql> ')
    # xterm is in application-cursor mode (JLine sent CSI ?1h): Up is SS3 A.
    s.send('\x1bOA\n')
    s.read('{"history":314159}\n'); s.read('kafcacheql> ')
    s.send('exit;\n'); s.finish(1)  # A prior statement failed, even though the session continued.
    for ending in ['quit', 'quit;', 'quit ;', 'exit', 'exit;', 'exit ;', 'qu\t', '\x04']:
        s = Session()
        # A new session has no previous session's history.
        s.send('\x1bOA' + 'SELECT 2718 AS fresh;\n')
        s.read('{"fresh":2718}\n'); s.read('kafcacheql> ')
        s.send(ending + ('\n' if ending != '\x04' else ''))
        s.finish(0)
    s = Session(offline=True)
    s.send('SELECT count(*) AS offline_completed FROM ' + topic + '-s\t;\n')
    s.read('{"offline_completed":0}\n'); s.read('kafcacheql> ')
    s.send('SELECT n FROM "' + topic + '";\n')
    s.read('{"n":7}\n'); s.read('kafcacheql> ')
    s.send('quit\n'); s.finish(0)
    # §14.1: a stalled background refresh cannot hold up a statement or its Ctrl-C cancellation.
    s = Session(stalled=True)
    open(os.path.join(syncdir, 'stall-refresh'), 'w').close()
    end = time.monotonic() + 10
    while not os.path.exists(os.path.join(syncdir, 'refresh-stalled')):
        assert time.monotonic() < end, 'background topic-list reply is stalled'
        time.sleep(.02)
    s.send('sElEc\t7 AS refresh_alive;\n')
    s.read('{"refresh_alive":7}\n', timeout=3); s.read('kafcacheql> ')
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
    s.read('{"after_cancel":42}\n'); s.read('kafcacheql> ')
    s.send('quit\n'); s.finish(1)
    print('PTY checks passed')
finally:
    if s: s.close()
