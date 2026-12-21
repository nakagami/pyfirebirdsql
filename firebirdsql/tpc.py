##############################################################################
# Copyright (c) 2009-2025, Hajime Nakagami<nakagami@gmail.com>
# All rights reserved.
#
# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:
#
# * Redistributions of source code must retain the above copyright notice, this
#   list of conditions and the following disclaimer.
#
# * Redistributions in binary form must reproduce the above copyright notice,
#  this list of conditions and the following disclaimer in the documentation
#  and/or other materials provided with the distribution.
#
# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
#
# Python DB-API 2.0 module for Firebird.
##############################################################################
"""Transaction IDs of the DB-API two-phase commit extension (PEP 249)."""
import struct
from typing import Any
from firebirdsql.err import ProgrammingError

# A prepared transaction carries its transaction ID as the description that
# Firebird keeps in RDB$TRANSACTIONS. The layout is the one Jaybird uses for XA
# transactions, so each driver can list and resolve what the other prepared:
# version, then format ID, global transaction ID and branch qualifier, each
# after its tag byte. Integers are 4 bytes, big endian.
TDR_VERSION = 1
TDR_XID_FORMAT_ID = 5
TDR_XID_GLOBAL_ID = 6
TDR_XID_BRANCH_ID = 4

MAX_ID_LENGTH = 64

# RDB$TRANSACTION_STATE = 1: in limbo, that is prepared and not resolved
RECOVER_QUERY = '''SELECT RDB$TRANSACTION_ID, RDB$TRANSACTION_DESCRIPTION
    FROM RDB$TRANSACTIONS WHERE RDB$TRANSACTION_STATE = 1
    ORDER BY RDB$TRANSACTION_ID'''

# The same for one of them, by its number: one row at most, however many are in limbo
LOOKUP_QUERY = '''SELECT RDB$TRANSACTION_DESCRIPTION
    FROM RDB$TRANSACTIONS WHERE RDB$TRANSACTION_ID = ? AND RDB$TRANSACTION_STATE = 1'''


class Xid(tuple):
    """Transaction ID: the sequence (format_id, gtrid, bqual).

    `transaction_id` is the number of the Firebird transaction for an ID
    returned by tpc_recover(), and None for any other.
    """
    transaction_id: int | None

    def __new__(cls, format_id: int, gtrid: str, bqual: str) -> 'Xid':
        if isinstance(format_id, bool) or not isinstance(format_id, int) or not 0 <= format_id < 2**31:
            raise ProgrammingError("xid: format_id must be an integer from 0 to 2147483647")
        for name, value in (('gtrid', gtrid), ('bqual', bqual)):
            if not isinstance(value, str):
                raise ProgrammingError("xid: %s must be a string" % (name,))
            if len(_id_to_bytes(value)) > MAX_ID_LENGTH:
                raise ProgrammingError("xid: %s must not be longer than %d bytes" % (name, MAX_ID_LENGTH))
        return cls._make(format_id, gtrid, bqual, None)

    @classmethod
    def _make(cls, format_id: int, gtrid: str, bqual: str, transaction_id: int | None) -> 'Xid':
        self = tuple.__new__(cls, (format_id, gtrid, bqual))
        self.transaction_id = transaction_id
        return self

    def __copy__(self) -> 'Xid':
        return type(self)._make(*self, self.transaction_id)

    def __deepcopy__(self, memo: dict[int, Any]) -> 'Xid':
        return self.__copy__()

    def __reduce__(self) -> tuple[Any, tuple[Any, ...]]:
        return type(self)._make, (*self, self.transaction_id)

    @property
    def format_id(self) -> int:
        return self[0]

    @property
    def gtrid(self) -> str:
        return self[1]

    @property
    def bqual(self) -> str:
        return self[2]

    def __repr__(self) -> str:
        return "Xid(format_id=%r, gtrid=%r, bqual=%r)" % tuple(self)


# An ID prepared by other software may hold any bytes: surrogateescape lets
# them survive the way to str and back.
def _id_to_bytes(s: str) -> bytes:
    try:
        return s.encode('utf-8', 'surrogateescape')
    except UnicodeEncodeError:
        raise ProgrammingError("xid: %r cannot be encoded as UTF-8" % (s,))


def to_xid(xid: Any) -> Xid:
    """Accept an Xid or a plain (format_id, gtrid, bqual) sequence."""
    if isinstance(xid, Xid):
        return xid
    if not isinstance(xid, (tuple, list)) or len(xid) != 3:
        raise ProgrammingError("xid must be made with Connection.xid() or be a (format_id, gtrid, bqual) sequence")
    return Xid(*xid)


def xid_to_description(xid: Xid) -> bytes:
    gtrid = _id_to_bytes(xid.gtrid)
    bqual = _id_to_bytes(xid.bqual)
    return (
        struct.pack('>BBi', TDR_VERSION, TDR_XID_FORMAT_ID, xid.format_id)
        + struct.pack('>Bi', TDR_XID_GLOBAL_ID, len(gtrid)) + gtrid
        + struct.pack('>Bi', TDR_XID_BRANCH_ID, len(bqual)) + bqual
    )


def description_to_xid(description: Any, transaction_id: int) -> Xid | None:
    """Return None for a description that is not a transaction ID, such as the
    ones the Firebird client library writes for its own distributed transactions."""
    if not isinstance(description, bytes):
        return None
    try:
        version, tag, format_id = struct.unpack_from('>BBi', description, 0)
        if version != TDR_VERSION or tag != TDR_XID_FORMAT_ID:
            return None
        pos = 6
        ids = []
        for expected in (TDR_XID_GLOBAL_ID, TDR_XID_BRANCH_ID):
            tag, length = struct.unpack_from('>Bi', description, pos)
            pos += 5
            if tag != expected or length < 0 or pos + length > len(description):
                return None
            ids.append(description[pos:pos+length].decode('utf-8', 'surrogateescape'))
            pos += length
    except struct.error:
        return None
    return Xid._make(format_id, ids[0], ids[1], transaction_id)


def check_found(xid: Xid, rows: list) -> int:
    """`rows` are the result of LOOKUP_QUERY for xid.transaction_id. The number
    belongs to the database that tpc_recover() was called for: on another one,
    it may stand for another transaction."""
    if len(rows) != 1 or description_to_xid(rows[0][0], xid.transaction_id) != xid:
        raise ProgrammingError("%r is not a prepared transaction of this database" % (xid,))
    return xid.transaction_id


def find_xid(xid: Any, recovered: list[Xid]) -> Xid:
    """Find the prepared transaction `xid` stands for."""
    xid = to_xid(xid)
    found = [
        x for x in recovered
        if x == xid and xid.transaction_id in (None, x.transaction_id)
    ]
    if not found:
        raise ProgrammingError("%r is not a prepared transaction of this database" % (xid,))
    if len(found) > 1:
        raise ProgrammingError(
            "%r was given to %d prepared transactions: pass one of the IDs returned by tpc_recover()"
            % (xid, len(found)))
    return found[0]
