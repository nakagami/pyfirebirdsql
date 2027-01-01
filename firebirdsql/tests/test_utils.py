import unittest
from firebirdsql import utils
from firebirdsql.tests.base import *    # noqa


class TestUtils(unittest.TestCase):
    def test_hex(self):
        s = b'37313243354638413244423832343634433444363430414539373130323541413530414236343930364434463034344638323245384146384135384144414242444245314546414241303042434344344344414138413935354243343343333630304245414239454242394244343141434335364533374631413438463137323933463234453837364235334545413641363037313244334639343337363930353642363332303234313638323742343030453136324138433039333844343832323734333037353835453042433144394444353245464137333330423238453431423743464345464439453835323346443131343430454535444539334138'
        b = utils.hex_to_bytes(s)
        self.assertEqual(b, b'712C5F8A2DB82464C4D640AE971025AA50AB64906D4F044F822E8AF8A58ADABBDBE1EFABA00BCCD4CDAA8A955BC43C3600BEAB9EBB9BD41ACC56E37F1A48F17293F24E876B53EEA6A60712D3F943769056B63202416827B400E162A8C0938D482274307585E0BC1D9DD52EFA7330B28E41B7CFCEFD9E8523FD11440EE5DE93A8')
        self.assertEqual(utils.bytes_to_hex(b), s)

    def test_parse_wire_crypt_dual_key_version(self):
        data = (
            b'\x00\x09Symmetric'
            b'\x01\x08ChaCha64'
            b'\x03\x11ChaCha64\x00nonce123'
            b'\x04\x04\x02\x00\x00\x00'
        )
        self.assertEqual(
            utils.parse_wire_crypt(data),
            (b'ChaCha64', b'nonce123', 2),
        )

    def test_parse_wire_crypt_legacy_dual_key_flag(self):
        data = (
            b'\x00\x09Symmetric'
            b'\x01\x04Arc4'
            b'\x04\x04\x01\x00\x00\x00'
        )
        plugin, nonce, version = utils.parse_wire_crypt(data)
        self.assertEqual((plugin, nonce, version), (b'Arc4', None, 2))
        session_key = bytes(range(16))
        read_key, write_key = utils.derive_wire_crypt_keys(
            session_key, dual=version >= 2)
        self.assertNotEqual(read_key, session_key)
        self.assertNotEqual(write_key, session_key)
        self.assertNotEqual(read_key, write_key)

    def test_parse_wire_crypt_shared_key_fallback(self):
        data = (
            b'\x00\x09Symmetric'
            b'\x01\x04Arc4'
        )
        plugin, nonce, version = utils.parse_wire_crypt(data)
        self.assertEqual((plugin, nonce, version), (b'Arc4', None, 1))
        session_key = bytes(range(16))
        self.assertEqual(
            utils.derive_wire_crypt_keys(session_key, dual=version >= 2),
            (session_key, session_key),
        )

    def test_derive_wire_crypt_keys(self):
        session_key = bytes(range(16))
        read_key, write_key = utils.derive_wire_crypt_keys(
            session_key, dual=True)
        self.assertEqual(
            read_key.hex(),
            'a8a3a36e6502d6298e9f10873dff0145'
            '1f55c07f50f964d5b81c2dde4909d1bf',
        )
        self.assertEqual(
            write_key.hex(),
            '436507c240a7d4bc9cc2108bbd1d5ab2'
            'e1e915405e182abab8aa2629f964e296',
        )
        self.assertEqual(
            utils.derive_wire_crypt_keys(session_key, dual=False),
            (session_key, session_key),
        )

    def test_dsn(self):
        self.assertEqual(utils.parse_dsn("user:password@localhost:3000/dbname"), ("localhost", 3000, "dbname", "user", "password"))
        self.assertEqual(utils.parse_dsn("user:password@localhost/dbname"), ("localhost", 3050, "dbname", "user", "password"))
        self.assertEqual(utils.parse_dsn("user:password@localhost/dir/dbname"), ("localhost", 3050, "/dir/dbname", "user", "password"))
        self.assertEqual(utils.parse_dsn("user:password@localhost/c:\\fbdata\\database.fdb"), ("localhost", 3050, "c:\\fbdata\\database.fdb", "user", "password"))
        self.assertEqual(utils.parse_dsn("user:password@localhost/c:/fbdata/database.fdb"), ("localhost", 3050, "c:/fbdata/database.fdb", "user", "password"))
        self.assertEqual(utils.parse_dsn("user@localhost:3000/dbname"), ("localhost", 3000, "dbname", "user", None))
        self.assertEqual(utils.parse_dsn("user@localhost/dbname"), ("localhost", 3050, "dbname", "user", None))
        self.assertEqual(utils.parse_dsn("user@localhost/dir/dbname"), ("localhost", 3050, "/dir/dbname", "user", None))
        self.assertEqual(utils.parse_dsn("user@localhost/c:\\fbdata\\database.fdb"), ("localhost", 3050, "c:\\fbdata\\database.fdb", "user", None))
        self.assertEqual(utils.parse_dsn("user@localhost/c:/fbdata/database.fdb"), ("localhost", 3050, "c:/fbdata/database.fdb", "user", None))
        self.assertEqual(utils.parse_dsn("localhost:3000/dbname"), ("localhost", 3000, "dbname", None, None))
        self.assertEqual(utils.parse_dsn("localhost/dbname"), ("localhost", 3050, "dbname", None, None))
        self.assertEqual(utils.parse_dsn("localhost/dir/dbname"), ("localhost", 3050, "/dir/dbname", None, None))
        self.assertEqual(utils.parse_dsn("localhost/c:\\fbdata\\database.fdb"), ("localhost", 3050, "c:\\fbdata\\database.fdb", None, None))
        self.assertEqual(utils.parse_dsn("localhost/c:/fbdata/database.fdb"), ("localhost", 3050, "c:/fbdata/database.fdb", None, None))
