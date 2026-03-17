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
        mailbox_id: str,
        key_bundle: dict[str, Any],
        fallback_key_bundle: dict[str, Any] | None,
        updated_ts: int,
    ) -> None:
        values = {
            "user_id": user_id,
            "mailbox_id": mailbox_id,
            "key_bundle": json_encoder.encode(key_bundle),
            "fallback_key_bundle": (
                json_encoder.encode(fallback_key_bundle)
                if fallback_key_bundle is not None
                else None
            ),
            "updated_ts": updated_ts,
        }

        await self.db_pool.simple_upsert(
            table="local_dm_mailboxes",
            keyvalues={"user_id": user_id},
            values=values,
            insertion_values=values,
            desc="upsert_local_dm_mailbox",
        )

    async def get_local_dm_mailbox(self, user_id: str) -> dict[str, Any] | None:
        row = await self.db_pool.simple_select_one(
            table="local_dm_mailboxes",
            keyvalues={"user_id": user_id},
            retcols=(
                "mailbox_id",
                "key_bundle",
                "fallback_key_bundle",
                "updated_ts",
            ),
            allow_none=True,
            desc="get_local_dm_mailbox",
        )
        if row is None:
            return None

        mailbox_id, key_bundle, fallback_key_bundle, updated_ts = row

        return {
            "user_id": user_id,
            "mailbox_id": mailbox_id,
            "key_bundle": db_to_json(key_bundle),
            "fallback_key_bundle": (
                db_to_json(fallback_key_bundle)
                if fallback_key_bundle is not None
                else None
            ),
            "updated_ts": updated_ts,
        }

    async def store_local_dm_envelope(
        self,
        *,
        recipient_user_id: str,
        recipient_mailbox_id: str,
        conversation_token: str,
        envelope_ciphertext: str,
        content_type: str,
        padded_length: int,
        server_received_ts: int,
        available_after_ts: int,
        expires_at_ts: int | None,
        is_noise: bool,
    ) -> int:
        def _store_local_dm_envelope_txn(txn: LoggingTransaction) -> int:
            stream_id = self._local_dm_envelope_id_gen.get_next()
            self.db_pool.simple_insert_txn(
                txn,
                table="local_dm_envelopes",
                values={
                    "stream_id": stream_id,
                    "recipient_user_id": recipient_user_id,
                    "recipient_mailbox_id": recipient_mailbox_id,
                    "conversation_token": conversation_token,
                    "envelope_ciphertext": envelope_ciphertext,
                    "content_type": content_type,
                    "padded_length": padded_length,
                    "server_received_ts": server_received_ts,
                    "available_after_ts": available_after_ts,
                    "expires_at_ts": expires_at_ts,
                    "is_noise": is_noise,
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
        recipient_user_id: str,
        from_stream_id: int,
        limit: int,
        now_ts: int,
    ) -> list[dict[str, Any]]:
        def _get_local_dm_envelopes_txn(
            txn: LoggingTransaction,
        ) -> list[dict[str, Any]]:
            sql = """
                SELECT stream_id, recipient_mailbox_id, conversation_token,
                       envelope_ciphertext, content_type, padded_length,
                       server_received_ts, available_after_ts, expires_at_ts, is_noise
                FROM local_dm_envelopes
                WHERE recipient_user_id = ?
                  AND stream_id > ?
                  AND available_after_ts <= ?
                  AND (expires_at_ts IS NULL OR expires_at_ts > ?)
                ORDER BY stream_id ASC
                LIMIT ?
            """
            txn.execute(
                sql,
                (
                    recipient_user_id,
                    from_stream_id,
                    now_ts,
                    now_ts,
                    limit,
                ),
            )
            return [
                {
                    "stream_id": stream_id,
                    "recipient_mailbox_id": recipient_mailbox_id,
                    "conversation_token": conversation_token,
                    "envelope_ciphertext": envelope_ciphertext,
                    "content_type": content_type,
                    "padded_length": padded_length,
                    "server_received_ts": server_received_ts,
                    "available_after_ts": available_after_ts,
                    "expires_at_ts": expires_at_ts,
                    "is_noise": is_noise,
                }
                for (
                    stream_id,
                    recipient_mailbox_id,
                    conversation_token,
                    envelope_ciphertext,
                    content_type,
                    padded_length,
                    server_received_ts,
                    available_after_ts,
                    expires_at_ts,
                    is_noise,
                ) in txn
            ]

        return await self.db_pool.runInteraction(
            "get_local_dm_envelopes",
            _get_local_dm_envelopes_txn,
        )

    async def delete_local_dm_envelopes(
        self,
        *,
        recipient_user_id: str,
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
                WHERE recipient_user_id = ?
                  AND {clause}
            """
            txn.execute(sql, [recipient_user_id, *args])
            return txn.rowcount

        return await self.db_pool.runInteraction(
            "delete_local_dm_envelopes",
            _delete_local_dm_envelopes_txn,
        )
