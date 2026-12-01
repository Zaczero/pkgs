"""System security contexts for PostgreSQL authentication, called only on a native blocking worker."""

from __future__ import annotations

import os
from importlib import import_module
from typing import Any


class Context:
    """An exclusively owned initiator; completion requires negotiated mutual authentication."""

    def __init__(self, service: str, host: str, negotiate: bool) -> None:
        if os.name == 'nt':
            provider = import_module('sspilib')
            raw = import_module('sspilib.raw')
            credential = provider.UserCredential(
                protocol='Negotiate' if negotiate else 'Kerberos',
                usage='initiate',
                # NTLM cannot authenticate the server. Do not offer it and rely on a
                # final context flag to discover that after credentials were used.
                protocol_list=['!ntlm'] if negotiate else None,
            )
            self._native: Any = provider.ClientSecurityContext(
                credential, f'{service}/{host}', flags=raw.IscReq.ISC_REQ_MUTUAL_AUTH
            )
            self._mutual = raw.IscRet.ISC_RET_MUTUAL_AUTH
        else:
            provider = import_module('gssapi')
            name = provider.Name(
                f'{service}@{host}', name_type=provider.NameType.hostbased_service
            )
            self._mutual = provider.RequirementFlag.mutual_authentication
            self._native = provider.SecurityContext(
                name=name,
                usage='initiate',
                mech=provider.MechType.kerberos,
                flags=[self._mutual],
            )

    def step(self, token: bytes | None) -> tuple[bytes, bool]:
        response = self._native.step(token)
        complete = bool(self._native.complete)
        if complete:
            mutual = (
                bool(self._native.attributes & self._mutual)
                if os.name == 'nt'
                else self._mutual in self._native.actual_flags
            )
            if not mutual:
                raise ValueError(
                    'system security context did not negotiate mutual authentication'
                )
        return response or b'', complete
