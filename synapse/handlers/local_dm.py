#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

import random
from typing import TYPE_CHECKING, Any

from synapse.api.errors import NotFoundError, SynapseError

if TYPE_CHECKING:
    from synapse.server import HomeServer


class LocalDmHandler:
    def __init__(self, hs: "HomeServer"):
        self._store = hs.get_datastores().main
        self._clock = hs.get_clock()
        self._server_name = hs.hostname
        self._jitter_max_ms = 150

    async def set_mailbox(
        self,
        *,
        user_id: str,
        mailbox_id: str,
        key_bundle: dict[str, Any],
        fallback_key_bundle: dict[str, Any] | None,
    ) -> None:
        await self._store.upsert_local_dm_mailbox(
            user_id=user_id,
            mailbox_id=mailbox_id,
            key_bundle=key_bundle,
            fallback_key_bundle=fallback_key_bundle,
            updated_ts=self._clock.time_msec(),
        )

    async def get_mailbox(self, user_id: str) -> dict[str, Any]:
        mailbox = await self._store.get_local_dm_mailbox(user_id)
        if mailbox is None:
            raise NotFoundError("Mailbox not found")
        return mailbox

    async def send_sealed_message(
        self,
        *,
        sender_user_id: str,
        recipient_user_id: str,
        conversation_token: str,
        envelope_ciphertext: str,
        content_type: str,
        padded_length: int | None,
        expires_in_ms: int | None,
        is_noise: bool,
    ) -> dict[str, int]:
        if not recipient_user_id.endswith(f":{self._server_name}"):
            raise SynapseError(400, "Recipient must be local to this homeserver")

        if await self._store.get_user_by_id(recipient_user_id) is None:
            raise NotFoundError("Recipient does not exist")

        recipient_mailbox = await self.get_mailbox(recipient_user_id)
        now = self._clock.time_msec()
        stream_id = await self._store.store_local_dm_envelope(
            recipient_user_id=recipient_user_id,
            recipient_mailbox_id=recipient_mailbox["mailbox_id"],
            conversation_token=conversation_token,
            envelope_ciphertext=envelope_ciphertext,
            content_type=content_type,
            padded_length=padded_length or len(envelope_ciphertext),
            server_received_ts=(now // 1000) * 1000,
            available_after_ts=now + random.randint(0, self._jitter_max_ms),
            expires_at_ts=(now + expires_in_ms) if expires_in_ms is not None else None,
            is_noise=is_noise,
        )
        return {
            "stream_id": stream_id,
            "queued_at": now,
        }

    async def sync(
        self,
        *,
        user_id: str,
        from_stream_id: int,
        limit: int,
    ) -> dict[str, Any]:
        now = self._clock.time_msec()
        envelopes = await self._store.get_local_dm_envelopes(
            recipient_user_id=user_id,
            from_stream_id=from_stream_id,
            limit=limit,
            now_ts=now,
        )
        next_batch = from_stream_id
        if envelopes:
            next_batch = envelopes[-1]["stream_id"]
        return {
            "next_batch": next_batch,
            "now": now,
            "envelopes": envelopes,
        }

    async def acknowledge(
        self,
        *,
        user_id: str,
        stream_ids: list[int],
    ) -> int:
        return await self._store.delete_local_dm_envelopes(
            recipient_user_id=user_id,
            stream_ids=stream_ids,
        )
