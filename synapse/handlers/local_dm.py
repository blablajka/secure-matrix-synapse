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
        self._rotation_grace_ms = 24 * 60 * 60 * 1000

    async def set_mailbox(
        self,
        *,
        user_id: str,
        device_id: str | None,
        mailbox_id: str,
        key_bundle: dict[str, Any],
        fallback_key_bundle: dict[str, Any] | None,
        replaces_mailbox_id: str | None,
    ) -> dict[str, Any]:
        if not device_id:
            raise SynapseError(400, "A device-scoped access token is required")

        now = self._clock.time_msec()
        key_version = await self._store.upsert_local_dm_mailbox(
            user_id=user_id,
            device_id=device_id,
            mailbox_id=mailbox_id,
            key_bundle=key_bundle,
            fallback_key_bundle=fallback_key_bundle,
            created_ts=now,
            updated_ts=now,
            replaces_mailbox_id=replaces_mailbox_id,
            drains_until_ts=now + self._rotation_grace_ms,
        )
        return {
            "mailbox_id": mailbox_id,
            "key_bundle": key_bundle,
            "fallback_key_bundle": fallback_key_bundle,
            "key_version": key_version,
            "state": "active",
        }

    async def get_mailbox(
        self,
        *,
        user_id: str,
        device_id: str | None,
    ) -> dict[str, Any]:
        if not device_id:
            raise SynapseError(400, "A device-scoped access token is required")

        mailbox = await self._store.get_local_dm_mailbox(
            user_id=user_id,
            device_id=device_id,
            now_ts=self._clock.time_msec(),
        )
        if mailbox is None:
            raise NotFoundError("Mailbox not found")
        return mailbox

    async def lookup_mailboxes(self, user_id: str) -> list[dict[str, Any]]:
        if not user_id.endswith(f":{self._server_name}"):
            raise SynapseError(400, "User must be local to this homeserver")

        if await self._store.get_user_by_id(user_id) is None:
            raise NotFoundError("Recipient does not exist")

        return await self._store.get_local_dm_mailboxes_for_user(
            user_id=user_id,
            now_ts=self._clock.time_msec(),
        )

    async def send_sealed_message(
        self,
        *,
        recipient_mailbox_id: str,
        envelope_ciphertext: str,
        padded_size_bucket: int | None,
        expires_in_ms: int | None,
    ) -> dict[str, int]:
        recipient_mailbox = await self._store.get_local_dm_mailbox_by_mailbox_id(
            recipient_mailbox_id=recipient_mailbox_id,
            now_ts=self._clock.time_msec(),
        )
        if recipient_mailbox is None:
            raise NotFoundError("Recipient mailbox not found")

        now = self._clock.time_msec()
        stream_id = await self._store.store_local_dm_envelope(
            recipient_mailbox_id=recipient_mailbox["mailbox_id"],
            envelope_ciphertext=envelope_ciphertext,
            padded_size_bucket=padded_size_bucket or len(envelope_ciphertext),
            available_after_ts=now + random.randint(0, self._jitter_max_ms),
            expires_at_ts=(now + expires_in_ms) if expires_in_ms is not None else None,
        )
        return {"cursor": stream_id}

    async def sync(
        self,
        *,
        user_id: str,
        device_id: str | None,
        from_stream_id: int,
        limit: int,
    ) -> dict[str, Any]:
        if not device_id:
            raise SynapseError(400, "A device-scoped access token is required")

        now = self._clock.time_msec()
        envelopes = await self._store.get_local_dm_envelopes(
            user_id=user_id,
            device_id=device_id,
            from_stream_id=from_stream_id,
            limit=limit,
            now_ts=now,
        )
        next_cursor = from_stream_id
        if envelopes:
            next_cursor = envelopes[-1]["cursor"]
        return {
            "next_cursor": next_cursor,
            "envelopes": envelopes,
        }

    async def acknowledge(
        self,
        *,
        user_id: str,
        device_id: str | None,
        stream_ids: list[int],
    ) -> int:
        if not device_id:
            raise SynapseError(400, "A device-scoped access token is required")

        return await self._store.delete_local_dm_envelopes(
            user_id=user_id,
            device_id=device_id,
            now_ts=self._clock.time_msec(),
            stream_ids=stream_ids,
        )
