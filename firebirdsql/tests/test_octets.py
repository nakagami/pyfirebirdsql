import uuid

from firebirdsql.tests.base import *    # noqa


class TestOctets(TestBase):
    "Binary data: CHARACTER SET OCTETS columns and bytes parameters"
    DATA = b'\x00\x01\xff\xfe\x80'

    def _round_trip(self, sql_type, value, many=False):
        cur = self.connection.cursor()
        cur.execute("RECREATE TABLE bin_data (x %s)" % sql_type)
        self.connection.commit()
        if many:
            cur.executemany("INSERT INTO bin_data VALUES (?)", [(value,), (value,)])
        else:
            cur.execute("INSERT INTO bin_data VALUES (?)", [value])
        self.connection.commit()
        cur.execute("SELECT x FROM bin_data")
        got = cur.fetchone()[0]
        self.connection.commit()
        return got

    def _utf8(self):
        self.connection.close()
        self.connection = firebirdsql.connect(
            auth_plugin_name=self.auth_plugin_name, wire_crypt=self.wire_crypt, host=self.host, port=self.port,
            database=self.database, user=self.user, password=self.password, charset='UTF8')

    def test_varchar_octets(self):
        self._utf8()
        got = self._round_trip("VARCHAR(10) CHARACTER SET OCTETS", self.DATA)
        self.assertEqual(got, self.DATA)
        self.assertIsInstance(got, bytes)
        self.assertEqual(self._round_trip("VARCHAR(10) CHARACTER SET OCTETS", self.DATA, many=True), self.DATA)

    def test_char_octets_uuid(self):
        self._utf8()
        u = uuid.UUID('12345678-9abc-def0-8123-456789abcdef').bytes
        self.assertEqual(self._round_trip("CHAR(16) CHARACTER SET OCTETS", u), u)

    def test_bytes_into_binary_blob(self):
        self._utf8()
        for data in (self.DATA * 3000, self.DATA * 20000, b'abc' * 100):
            got = self._round_trip("BLOB SUB_TYPE BINARY", data)
            if hasattr(got, 'read'):
                got = got.read()
            self.assertEqual(got, data)

    def test_bytes_into_text_column(self):
        "bytes that are valid text may still be stored in a text column"
        self._utf8()
        self.assertEqual(self._round_trip("VARCHAR(40) CHARACTER SET UTF8", 'k\u016f\u0148'.encode('utf-8')), 'k\u016f\u0148')
        self.assertEqual(self._round_trip("VARCHAR(40) CHARACTER SET UTF8", 'k\u016f\u0148 text'), 'k\u016f\u0148 text')
