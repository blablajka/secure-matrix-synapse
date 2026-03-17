#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

from typing import TYPE_CHECKING, Any

from synapse.storage.database import (
    DatabasePool,
    LoggingDatabaseConnection,
    LoggingTransaction,
)
from synapse.storage._base import SQLBaseStore, db_to_json, make_in_list_sql_clause
from synapse.storage.util.id_generators import IdGenerator
from synapse.util.json import json_encoder

if TYPE_CHECKING:
    from synapse.server import HomeServer


class LocalDmStore(SQLBaseStore):
    def __init__(
        self,
        database: DatabasePool,
        db_conn: LoggingDatabaseConnection,
        hs: "HomeServer",
    ):
        super().__init__(database, db_conn, hs)
        self._local_dm_envelope_id_gen = IdGenerator(
            db_conn, "local_dm_envelopes", "stream_id"
        )

    async def upsert_local_dm_mailbox(
        self,
        user_id: str,
        device_id: str,
        mailbox_id: str,
        key_bundle: dict[str, Any],
        fallback_key_bundle: dict[str, Any] | None,
        created_ts: int,
        updated_ts: int,
        replaces_mailbox_id: str | None,
        drains_until_ts: int,
    ) -> int:
        def _upsert_local_dm_mailbox_txn(txn: LoggingTransaction) -> int:
            txn.execute(
                """
                SELECT COALESCE(MAX(key_version), 0)
                FROM local_dm_mailboxes
                WHERE user_id = ? AND device_id = ?
                """,
                (user_id, device_id),
            )
            current_version = txn.fetchone()[0]
            key_version = int(current_version) + 1

            if replaces_mailbox_id:
                txn.execute(
                    """
                    UPDATE local_dm_mailboxes
                    SET state = 'draining',
                        drains_until_ts = ?,
                        updated_ts = ?
                    WHERE user_id = ?
                      AND device_id = ?
                      AND mailbox_id = ?
                    """,
                    (drains_until_ts, updated_ts, user_id, device_id, replaces_mailbox_id),
                )

            txn.execute(
                """
                UPDATE local_dm_mailboxes
                SET state = 'inactive',
                    updated_ts = ?,
                    drains_until_ts = NULL
                WHERE user_id = ?
                  AND device_id = ?
                  AND state = 'active'
                  AND mailbox_id <> ?
                """,
                (updated_ts, user_id, device_id, mailbox_id),
            )

            self.db_pool.simple_upsert_txn(
                txn,
                table="local_dm_mailboxes",
                keyvalues={"mailbox_id": mailbox_id},
                values={
                    "user_id": user_id,
                    "device_id": device_id,
                    "key_bundle": json_encoder.encode(key_bundle),
                    "fallback_key_bundle": (
                        json_encoder.encode(fallback_key_bundle)
                        if fallback_key_bundle is not None
                        else None
                    ),
                    "key_version": key_version,
                    "state": "active",
                    "created_ts": created_ts,
                    "updated_ts": updated_ts,
                    "drains_until_ts": None,
                },
                insertion_values={
                    "mailbox_id": mailbox_id,
                    "user_id": user_id,
                    "device_id": device_id,
                    "key_bundle": json_encoder.encode(key_bundle),
                    "fallback_key_bundle": (
                        json_encoder.encode(fallback_key_bundle)
                        if fallback_key_bundle is not None
                        else None
                    ),
                    "key_version": key_version,
                    "state": "active",
                    "created_ts": created_ts,
                    "updated_ts": updated_ts,
                    "drains_until_ts": None,
                },
            )
            return key_version

        return await self.db_pool.runInteraction(
            "upsert_local_dm_mailbox",
            _upsert_local_dm_mailbox_txn,
        )

    def _mailbox_row_to_dict(
        self,
        row: tuple[str, str, str, str, str | None, int, str],
    ) -> dict[str, Any]:
        (
            _user_id,
            _device_id,
            mailbox_id,
            key_bundle,
            fallback_key_bundle,
            key_version,
            state,
        ) = row
        return {
            "mailbox_id": mailbox_id,
            "key_bundle": db_to_json(key_bundle),
            "fallback_key_bundle": (
                db_to_json(fallback_key_bundle)
                if fallback_key_bundle is not None
                else None
            ),
            "key_version": key_version,
            "state": state,
        }

    async def get_local_dm_mailbox(
        self,
        *,
        user_id: str,
        device_id: str,
        now_ts: int,
    ) -> dict[str, Any] | None:
        row = await self.db_pool.simple_select_one(
            table="local_dm_mailboxes",
            keyvalues={"user_id": user_id, "device_id": device_id, "state": "active"},
            retcols=(
                "user_id",
                "device_id",
                "mailbox_id",
                "key_bundle",
                "fallback_key_bundle",
                "key_version",
                "state",
            ),
            allow_none=True,
            desc="get_local_dm_mailbox",
        )
        if row is not None:
            return self._mailbox_row_to_dict(row)

        def _get_draining_mailbox_txn(
            txn: LoggingTransaction,
        ) -> tuple[str, str, str, str, str | None, int, str] | None:
            txn.execute(
                """
                SELECT user_id, device_id, mailbox_id, key_bundle, fallback_key_bundle,
                       key_version, state
                FROM local_dm_mailboxes
                WHERE user_id = ?
                  AND device_id = ?
                  AND state = 'draining'
                  AND drains_until_ts > ?
                ORDER BY updated_ts DESC
                LIMIT 1
                """,
                (user_id, device_id, now_ts),
            )
            return txn.fetchone()

        row = await self.db_pool.runInteraction(
            "get_local_dm_draining_mailbox",
            _get_draining_mailbox_txn,
        )
        return self._mailbox_row_to_dict(row) if row is not None else None

    async def get_local_dm_mailboxes_for_user(
        self,
        *,
        user_id: str,
        now_ts: int,
    ) -> list[dict[str, Any]]:
        def _get_local_dm_mailboxes_for_user_txn(
            txn: LoggingTransaction,
        ) -> list[dict[str, Any]]:
            txn.execute(
                """
                SELECT user_id, device_id, mailbox_id, key_bundle, fallback_key_bundle,
                       key_version, state
                FROM local_dm_mailboxes
                WHERE user_id = ?
                  AND (
                    state = 'active'
                    OR (state = 'draining' AND drains_until_ts > ?)
                  )
                ORDER BY device_id ASC, key_version DESC
                """,
                (user_id, now_ts),
            )
            return [self._mailbox_row_to_dict(row) for row in txn]

        return await self.db_pool.runInteraction(
            "get_local_dm_mailboxes_for_user",
            _get_local_dm_mailboxes_for_user_txn,
        )

    async def get_local_dm_mailbox_by_mailbox_id(
        self,
        *,
        recipient_mailbox_id: str,
        now_ts: int,
    ) -> dict[str, Any] | None:
        def _get_local_dm_mailbox_by_mailbox_id_txn(
            txn: LoggingTransaction,
        ) -> tuple[str, str, str, str, str | None, int, str] | None:
            txn.execute(
                """
                SELECT user_id, device_id, mailbox_id, key_bundle, fallback_key_bundle,
                       key_version, state
                FROM local_dm_mailboxes
                WHERE mailbox_id = ?
                  AND (
                    state = 'active'
                    OR (state = 'draining' AND drains_until_ts > ?)
                  )
                LIMIT 1
                """,
                (recipient_mailbox_id, now_ts),
            )
            return txn.fetchone()

        row = await self.db_pool.runInteraction(
            "get_local_dm_mailbox_by_mailbox_id",
            _get_local_dm_mailbox_by_mailbox_id_txn,
        )
        return self._mailbox_row_to_dict(row) if row is not None else None

    async def store_local_dm_envelope(
        self,
        *,
        recipient_mailbox_id: str,
        envelope_ciphertext: str,
        padded_size_bucket: int,
        available_after_ts: int,
        expires_at_ts: int | None,
    ) -> int:
        def _store_local_dm_envelope_txn(txn: LoggingTransaction) -> int:
            stream_id = self._local_dm_envelope_id_gen.get_next()
            self.db_pool.simple_insert_txn(
                txn,
                table="local_dm_envelopes",
                values={
                    "stream_id": stream_id,
                    "recipient_mailbox_id": recipient_mailbox_id,
                    "envelope_ciphertext": envelope_ciphertext,
                    "padded_size_bucket": padded_size_bucket,
                    "available_after_ts": available_after_ts,
                    "expires_at_ts": expires_at_ts,
                },
            )
            return stream_id

        return await self.db_pool.runInteraction(
            "store_local_dm_envelope",
            _store_local_dm_envelope_txn,
        )

    async def get_local_dm_envelopes(
        self,
        *,
        user_id: str,
        device_id: str,
        from_stream_id: int,
        limit: int,
        now_ts: int,
    ) -> list[dict[str, Any]]:
        def _get_local_dm_envelopes_txn(
            txn: LoggingTransaction,
        ) -> list[dict[str, Any]]:
            sql = """
                SELECT e.stream_id, e.envelope_ciphertext, e.padded_size_bucket
                FROM local_dm_envelopes
                INNER JOIN local_dm_mailboxes AS m
                    ON m.mailbox_id = e.recipient_mailbox_id
                WHERE m.user_id = ?
                  AND m.device_id = ?
                  AND (
                    m.state = 'active'
                    OR (m.state = 'draining' AND m.drains_until_ts > ?)
                  )
                  AND e.stream_id > ?
                  AND e.available_after_ts <= ?
                  AND (e.expires_at_ts IS NULL OR e.expires_at_ts > ?)
                ORDER BY e.stream_id ASC
                LIMIT ?
            """
            txn.execute(
                sql,
                (
                    user_id,
                    device_id,
                    now_ts,
                    from_stream_id,
                    now_ts,
                    now_ts,
                    limit,
                ),
            )
            return [
                {
                    "cursor": stream_id,
                    "envelope_ciphertext": envelope_ciphertext,
                    "padded_size_bucket": padded_size_bucket,
                }
                for (stream_id, envelope_ciphertext, padded_size_bucket) in txn
            ]

        return await self.db_pool.runInteraction(
            "get_local_dm_envelopes",
            _get_local_dm_envelopes_txn,
        )

    async def delete_local_dm_envelopes(
        self,
        *,
        user_id: str,
        device_id: str,
        now_ts: int,
        stream_ids: list[int],
    ) -> int:
        if not stream_ids:
            return 0

        def _delete_local_dm_envelopes_txn(txn: LoggingTransaction) -> int:
            clause, args = make_in_list_sql_clause(
                txn.database_engine,
                "stream_id",
                stream_ids,
            )
            sql = f"""
                DELETE FROM local_dm_envelopes
                WHERE {clause}
                  AND recipient_mailbox_id IN (
                    SELECT mailbox_id
                    FROM local_dm_mailboxes
                    WHERE user_id = ?
                      AND device_id = ?
                      AND (
                        state = 'active'
                        OR (state = 'draining' AND drains_until_ts > ?)
                      )
                  )
            """
            txn.execute(sql, [*args, user_id, device_id, now_ts])
            return txn.rowcount

        return await self.db_pool.runInteraction(
            "delete_local_dm_envelopes",
            _delete_local_dm_envelopes_txn,
        )
