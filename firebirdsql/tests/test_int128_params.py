import decimal
import unittest

from firebirdsql.tests.base import *    # noqa
from firebirdsql.consts import *        # noqa


class TestInt128Params(TestBase):
    "Parameters that do not fit in 64 bits"

    def _round_trip(self, sql_type, value, many=False):
        cur = self.connection.cursor()
        cur.execute("RECREATE TABLE big_param (x %s)" % sql_type)
        self.connection.commit()
        if many:
            cur.executemany("INSERT INTO big_param VALUES (?)", [(value,), (value,)])
        else:
            cur.execute("INSERT INTO big_param VALUES (?)", [value])
        self.connection.commit()
        cur.execute("SELECT x FROM big_param")
        got = cur.fetchone()[0]
        self.connection.commit()
        return got

    def test_bigint_limits(self):
        for v in (2**62, 2**63 - 1, -2**63, 2**31, -2**31 - 1):
            self.assertEqual(self._round_trip("BIGINT", v), v)

    def test_scaled_decimal(self):
        for v in ("1234567890123456.78", "-0.05", "0.00", "-1234567890123456.78"):
            self.assertEqual(self._round_trip("NUMERIC(18,2)", decimal.Decimal(v)), decimal.Decimal(v))

    def test_int128(self):
        if self.connection.accept_version < PROTOCOL_VERSION16:
            self.skipTest("INT128 needs Firebird 4")
        for v in (2**100, -2**90, 2**127 - 1, -2**127, 2**64, -2**63 - 1):
            self.assertEqual(self._round_trip("INT128", v), v)
        self.assertEqual(self._round_trip("INT128", 2**100, many=True), 2**100)

    def test_numeric38(self):
        if self.connection.accept_version < PROTOCOL_VERSION16:
            self.skipTest("NUMERIC(38) needs Firebird 4")
        for v in ("12345678901234567890.123456", "-12345678901234567890.123456",
                  "99999999999999999999999999999999.999999"):
            self.assertEqual(self._round_trip("NUMERIC(38,6)", decimal.Decimal(v)), decimal.Decimal(v))

    def test_decfloat(self):
        if self.connection.accept_version < PROTOCOL_VERSION16:
            self.skipTest("DECFLOAT needs Firebird 4")
        for v in ("1234567890123456789012345678901234", "1E+100", "1E-6000", "-1.234E+6000"):
            self.assertEqual(self._round_trip("DECFLOAT(34)", decimal.Decimal(v)), decimal.Decimal(v))

    def test_too_large_is_an_error(self):
        "A value that fits nowhere must raise, not be stored as something else"
        cur = self.connection.cursor()
        cur.execute("RECREATE TABLE big_param (x BIGINT)")
        self.connection.commit()
        with self.assertRaises(Exception):
            cur.execute("INSERT INTO big_param VALUES (?)", [2**200])
        self.connection.rollback()
