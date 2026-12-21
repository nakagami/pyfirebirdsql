import asyncio
import copy
import pickle
import unittest

import firebirdsql
from firebirdsql.tests import base
from firebirdsql.tpc import Xid, description_to_xid, xid_to_description


class TestXid(unittest.TestCase):
    def test_sequence(self):
        xid = firebirdsql.Xid(1, 'global', 'branch')
        self.assertEqual(len(xid), 3)
        self.assertEqual((xid[0], xid[1], xid[2]), (1, 'global', 'branch'))
        self.assertEqual((xid.format_id, xid.gtrid, xid.bqual), (1, 'global', 'branch'))
        self.assertEqual(xid, (1, 'global', 'branch'))
        self.assertIsNone(xid.transaction_id)
        self.assertEqual(copy.deepcopy(xid), xid)

        recovered = Xid._make(-2, 'global', 'branch', 42)
        for copied in (copy.copy(recovered), copy.deepcopy(recovered),
                       pickle.loads(pickle.dumps(recovered))):
            self.assertEqual(copied, recovered)
            self.assertEqual(copied.transaction_id, 42)

    def test_invalid(self):
        for args in [
            (-1, 'g', 'b'), (2**31, 'g', 'b'), ('1', 'g', 'b'), (True, 'g', 'b'),
            (1, b'g', 'b'), (1, 'g', None), (1, 'g' * 65, 'b'), (1, 'g', 'b' * 65),
            (1, '\u3042' * 22, 'b'), (1, '\ud800', 'b'),
        ]:
            with self.assertRaises(firebirdsql.ProgrammingError, msg=repr(args)):
                firebirdsql.Xid(*args)
        firebirdsql.Xid(0, '', '')
        firebirdsql.Xid(2**31 - 1, 'g' * 64, 'b' * 64)

    def test_description(self):
        # the layout Jaybird stores
        xid = firebirdsql.Xid(258, 'ab', 'c')
        description = b'\x01\x05\x00\x00\x01\x02\x06\x00\x00\x00\x02ab\x04\x00\x00\x00\x01c'
        self.assertEqual(xid_to_description(xid), description)
        found = description_to_xid(description, 42)
        self.assertEqual(found, xid)
        self.assertEqual(found.transaction_id, 42)

        # binary IDs of other software survive the round trip
        binary = b'\x01\x05\xff\xff\xff\xfe\x06\x00\x00\x00\x02\xff\x00\x04\x00\x00\x00\x00'
        self.assertEqual(xid_to_description(description_to_xid(binary, 1)), binary)

        # not transaction IDs: empty, written by the client library, cut short
        for other in [None, b'', b'\x01', b'\x01\x01\x04host\x02\x02db'] + [
                description[:n] for n in range(len(description))]:
            self.assertIsNone(description_to_xid(other, 1))


class TestTwoPhaseCommit(base.TestBase):
    def connect(self):
        return firebirdsql.connect(
            auth_plugin_name=self.auth_plugin_name,
            wire_crypt=self.wire_crypt,
            host=self.host,
            port=self.port,
            database=self.database,
            user=self.user,
            password=self.password,
        )

    def setUp(self):
        super().setUp()
        cur = self.connection.cursor()
        cur.execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY)")
        self.connection.commit()
        cur.close()

    def ids(self):
        conn = self.connect()
        cur = conn.cursor()
        cur.execute("SELECT id FROM t ORDER BY id")
        r = [row[0] for row in cur.fetchall()]
        conn.close()
        return r

    def prepare_and_close(self, xid, value):
        "Leave a transaction in limbo"
        conn = self.connect()
        conn.tpc_begin(xid)
        conn.cursor().execute("INSERT INTO t VALUES (?)", (value,))
        conn.tpc_prepare()
        conn.close()

    def test_commit(self):
        conn = self.connection
        xid = conn.xid(1, 'commit', 'a')
        conn.tpc_begin(xid)
        cur = conn.cursor()
        cur.execute("INSERT INTO t VALUES (1)")
        cur.executemany("INSERT INTO t VALUES (?)", [(2,), (3,)])
        conn.tpc_prepare()
        self.assertEqual(conn.tpc_recover(), [xid])
        conn.tpc_commit()
        self.assertEqual(conn.tpc_recover(), [])
        self.assertEqual(self.ids(), [1, 2, 3])

        # the connection and the cursor go on with ordinary transactions
        cur.execute("INSERT INTO t VALUES (4)")
        conn.commit()
        cur.execute("INSERT INTO t VALUES (5)")
        conn.rollback()
        self.assertEqual(self.ids(), [1, 2, 3, 4])

        # and the ID can be used again
        conn.tpc_begin(xid)
        cur.execute("INSERT INTO t VALUES (6)")
        conn.tpc_prepare()
        conn.tpc_commit()
        self.assertEqual(self.ids(), [1, 2, 3, 4, 6])

    def test_one_phase_commit(self):
        conn = self.connection
        conn.tpc_begin((1, 'one phase', ''))
        conn.cursor().execute("INSERT INTO t VALUES (1)")
        conn.tpc_commit()
        self.assertEqual(self.ids(), [1])

    def test_rollback(self):
        conn = self.connection
        for prepare in (False, True):
            conn.tpc_begin(conn.xid(1, 'rollback', 'a'))
            conn.cursor().execute("INSERT INTO t VALUES (1)")
            if prepare:
                conn.tpc_prepare()
            conn.tpc_rollback()
            self.assertEqual(self.ids(), [])
            self.assertEqual(conn.tpc_recover(), [])

    def test_nothing_executed(self):
        conn = self.connection
        conn.tpc_begin(conn.xid(1, 'empty', ''))
        conn.tpc_prepare()
        conn.tpc_commit()
        conn.tpc_begin(conn.xid(1, 'empty', ''))
        conn.tpc_rollback()

    def test_savepoint(self):
        conn = self.connection
        conn.tpc_begin(conn.xid(1, 'savepoint', ''))
        cur = conn.cursor()
        cur.execute("INSERT INTO t VALUES (1)")
        conn.savepoint('A')
        cur.execute("INSERT INTO t VALUES (2)")
        conn.rollback(savepoint='A')
        conn.tpc_prepare()
        with self.assertRaises(firebirdsql.ProgrammingError):
            conn.savepoint('B')
        with self.assertRaises(firebirdsql.ProgrammingError):
            conn.rollback(savepoint='A')
        conn.tpc_commit()
        self.assertEqual(self.ids(), [1])

    def test_invalid_state(self):
        conn = self.connection
        xid = conn.xid(1, 'state', '')
        error = firebirdsql.ProgrammingError

        # no two-phase commit transaction
        for method in (conn.tpc_prepare, conn.tpc_commit, conn.tpc_rollback):
            self.assertRaises(error, method)
        for bad in (None, 'abc', (1, 'a'), 5):
            self.assertRaises(error, conn.tpc_begin, bad)

        # inside an ordinary transaction
        cur = conn.cursor()
        cur.execute("INSERT INTO t VALUES (1)")
        self.assertRaises(error, conn.tpc_begin, xid)
        self.assertRaises(error, conn.tpc_commit, xid)
        self.assertRaises(error, conn.tpc_rollback, xid)
        self.assertRaises(error, conn.tpc_prepare)
        conn.rollback()

        # begun
        conn.tpc_begin(xid)
        cur.execute("INSERT INTO t VALUES (2)")
        for method in (conn.commit, conn.rollback, conn.begin):
            self.assertRaises(error, method)
        self.assertRaises(error, conn.commit, retaining=True)
        self.assertRaises(error, conn.tpc_begin, xid)
        self.assertRaises(error, conn.tpc_commit, xid)
        self.assertRaises(error, conn.set_autocommit, True)

        # prepared
        conn.tpc_prepare()
        for method in (conn.commit, conn.rollback, conn.begin, conn.tpc_prepare):
            self.assertRaises(error, method)
        self.assertRaises(error, cur.execute, "INSERT INTO t VALUES (3)")
        self.assertRaises(error, cur.executemany, "INSERT INTO t VALUES (?)", [(3,)])
        self.assertRaises(error, conn.execute_immediate, "INSERT INTO t VALUES (3)")
        conn.tpc_commit()
        self.assertEqual(self.ids(), [2])

    def test_autocommit(self):
        self.connection.set_autocommit(True)
        with self.assertRaises(firebirdsql.ProgrammingError):
            self.connection.tpc_begin((1, 'autocommit', ''))

        self.connection.set_autocommit(False)
        cur = self.connection.cursor()
        self.connection.set_autocommit(True)
        cur.execute("INSERT INTO t VALUES (1)")
        self.connection.set_autocommit(False)
        self.connection.tpc_begin(self.connection.xid(1, 'retained', ''))
        cur.execute("INSERT INTO t VALUES (2)")
        self.connection.tpc_prepare()
        self.connection.tpc_commit()
        self.assertEqual(self.ids(), [1, 2])

    def test_explicit_transaction_state(self):
        conn = self.connection
        conn.begin()
        with self.assertRaises(firebirdsql.ProgrammingError):
            conn.tpc_begin(conn.xid(1, 'explicit', ''))
        conn.rollback()
        conn.tpc_begin(conn.xid(1, 'explicit', ''))
        conn.tpc_commit()

        xid = conn.xid(1, 'autocommit recover', '')
        self.prepare_and_close(xid, 1)
        conn.set_autocommit(True)
        conn.cursor().execute("SELECT 1 FROM RDB$DATABASE").fetchone()
        conn.tpc_commit(xid)
        self.assertEqual(self.ids(), [1])

    def test_close_unprepared(self):
        conn = self.connect()
        conn.tpc_begin(conn.xid(1, 'unprepared', ''))
        conn.cursor().execute("INSERT INTO t VALUES (1)")
        conn.close()
        self.assertEqual(self.connection.tpc_recover(), [])
        self.assertEqual(self.ids(), [])

    def test_recover(self):
        conn = self.connection
        a = conn.xid(7, 'recover', 'a')
        b = conn.xid(7, 'recover', 'b')
        self.prepare_and_close(a, 1)
        self.prepare_and_close(b, 2)
        recovered = conn.tpc_recover()
        self.assertEqual(recovered, [a, b])
        self.assertTrue(all(xid.transaction_id for xid in recovered))

        conn.tpc_commit(a)              # an equal ID
        conn.tpc_rollback(recovered[1]) # or one from tpc_recover()
        self.assertEqual(conn.tpc_recover(), [])
        self.assertEqual(self.ids(), [1])

        # already resolved, or never seen
        for xid in (a, recovered[0], (7, 'unknown', '')):
            with self.assertRaises(firebirdsql.ProgrammingError):
                conn.tpc_commit(xid)

        # the connection is still good
        conn.cursor().execute("INSERT INTO t VALUES (3)")
        conn.commit()
        self.assertEqual(self.ids(), [1, 3])

    def test_recover_forged_number(self):
        # A number from tpc_recover() that does not belong to the ID, as it
        # may happen with an ID of another database
        conn = self.connection
        a, b = conn.xid(7, 'forged', 'a'), conn.xid(7, 'forged', 'b')
        self.prepare_and_close(a, 1)
        self.prepare_and_close(b, 2)
        recovered_a, recovered_b = conn.tpc_recover()
        forged = Xid._make(7, 'forged', 'a', recovered_b.transaction_id)
        for resolve in (conn.tpc_commit, conn.tpc_rollback):
            with self.assertRaises(firebirdsql.ProgrammingError):
                resolve(forged)
        self.assertEqual(conn.tpc_recover(), [a, b])
        conn.tpc_commit(recovered_a)
        conn.tpc_rollback(recovered_b)
        self.assertEqual(self.ids(), [1])

    def test_recover_same_xid(self):
        # Firebird does not require the IDs to be unique
        conn = self.connection
        xid = conn.xid(1, 'same', '')
        self.prepare_and_close(xid, 1)
        self.prepare_and_close(xid, 2)
        with self.assertRaises(firebirdsql.ProgrammingError):
            conn.tpc_commit(xid)
        first, second = conn.tpc_recover()
        conn.tpc_rollback(first)
        conn.tpc_commit(second)
        self.assertEqual(self.ids(), [2])

    def test_recover_inside_transaction(self):
        conn = self.connection
        xid = conn.xid(1, 'inside', '')
        self.prepare_and_close(xid, 1)
        cur = conn.cursor()
        cur.execute("INSERT INTO t VALUES (2)")
        self.assertEqual(conn.tpc_recover(), [xid])
        conn.commit()
        conn.tpc_commit(xid)
        self.assertEqual(self.ids(), [1, 2])

    def test_lost_connection(self):
        conn = self.connect()
        xid = conn.xid(1, 'lost', '')
        conn.tpc_begin(xid)
        conn.cursor().execute("INSERT INTO t VALUES (1)")
        conn.tpc_prepare()
        conn.sock.close()               # the server sees the client go away
        conn.sock = None
        self.assertEqual(self.connection.tpc_recover(), [xid])
        self.connection.tpc_commit(xid)
        self.assertEqual(self.ids(), [1])

    def test_with_statement(self):
        with self.assertRaises(ZeroDivisionError):
            with self.connect() as conn:
                conn.tpc_begin(conn.xid(1, 'with', 'a'))
                conn.cursor().execute("INSERT INTO t VALUES (1)")
                1 / 0
        self.assertEqual(self.connection.tpc_recover(), [])

        with self.connect() as conn:
            conn.tpc_begin(conn.xid(1, 'with', 'b'))
            conn.cursor().execute("INSERT INTO t VALUES (2)")
            conn.tpc_prepare()
        self.connection.tpc_commit((1, 'with', 'b'))
        self.assertEqual(self.ids(), [2])

        # work that was neither prepared nor committed is not lost silently
        conn = self.connect()
        with self.assertRaises(firebirdsql.ProgrammingError):
            with conn:
                conn.tpc_begin(conn.xid(1, 'with', 'c'))
        self.assertTrue(conn.is_disconnect())
        conn.close()

    def test_two_databases(self):
        import tempfile
        other_name = tempfile.mktemp()
        other = firebirdsql.create_database(
            auth_plugin_name=self.auth_plugin_name, wire_crypt=self.wire_crypt,
            host=self.host, port=self.port, database=other_name,
            user=self.user, password=self.password)
        other.cursor().execute("CREATE TABLE t (id INTEGER NOT NULL PRIMARY KEY)")
        other.commit()
        conns = [self.connection, other]
        for value, fail in ((1, False), (2, True)):
            for i, conn in enumerate(conns):
                conn.tpc_begin(conn.xid(1, 'transfer %d' % value, 'db%d' % i))
                conn.cursor().execute("INSERT INTO t VALUES (?)", (value,))
            for conn in conns:
                conn.tpc_prepare()
            for conn in conns:
                conn.tpc_rollback() if fail else conn.tpc_commit()
        for conn in conns:
            cur = conn.cursor()
            cur.execute("SELECT id FROM t")
            self.assertEqual([tuple(r) for r in cur.fetchall()], [(1,)])
        other.close()

    def test_aio(self):
        async def connect():
            return await firebirdsql.aio.connect(
                auth_plugin_name=self.auth_plugin_name,
                wire_crypt=self.wire_crypt,
                host=self.host,
                port=self.port,
                database=self.database,
                user=self.user,
                password=self.password,
            )

        async def _test():
            error = firebirdsql.ProgrammingError
            conn = await connect()
            with self.assertRaises(error):
                await conn.tpc_prepare()
            xid = conn.xid(1, 'aio', 'a')
            await conn.tpc_begin(xid)
            cur = conn.cursor()
            await cur.execute("INSERT INTO t VALUES (1)")
            with self.assertRaises(error):
                await conn.commit()
            with self.assertRaises(error):
                await conn.begin()
            await conn.tpc_prepare()
            with self.assertRaises(error):
                await cur.execute("INSERT INTO t VALUES (2)")
            self.assertEqual(await conn.tpc_recover(), [xid])
            await conn.tpc_commit()
            self.assertEqual(await conn.tpc_recover(), [])

            await conn.tpc_begin(xid)
            await cur.execute("INSERT INTO t VALUES (3)")
            await conn.tpc_rollback()
            await cur.execute("INSERT INTO t VALUES (4)")
            await conn.commit()
            await conn.close()

            # recovery from another connection
            for value, name in ((5, 'commit'), (6, 'rollback')):
                async with await connect() as conn:
                    await conn.tpc_begin(conn.xid(1, name, ''))
                    await conn.cursor().execute("INSERT INTO t VALUES (?)", (value,))
                    await conn.tpc_prepare()
            conn = await connect()
            commit, rollback = await conn.tpc_recover()
            await conn.tpc_commit(commit)
            await conn.tpc_rollback(rollback)
            self.assertEqual(await conn.tpc_recover(), [])
            with self.assertRaises(error):
                await conn.tpc_commit(commit)
            await conn.close()

            conn = await connect()
            await conn.begin()
            with self.assertRaises(error):
                await conn.tpc_begin(conn.xid(1, 'aio explicit', ''))
            await conn.rollback()
            await conn.tpc_begin(conn.xid(1, 'aio explicit', ''))
            await conn.tpc_commit()
            cur = conn.cursor()
            await conn.set_autocommit(True)
            await cur.execute("INSERT INTO t VALUES (7)")
            await conn.set_autocommit(False)
            await conn.tpc_begin(conn.xid(1, 'aio retained', ''))
            await cur.execute("INSERT INTO t VALUES (8)")
            await conn.tpc_commit()
            await conn.close()
        asyncio.run(_test())
        self.assertEqual(self.ids(), [1, 4, 5, 7, 8])
