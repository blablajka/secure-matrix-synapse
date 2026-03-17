#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

from typing import TYPE_CHECKING, Any

from synapse.api.errors import SynapseError
from synapse.http.server import DirectServeJsonResource
from synapse.http.servlet import parse_integer, parse_json_object_from_request, parse_string
from synapse.http.site import SynapseRequest
from synapse.types import JsonDict

if TYPE_CHECKING:
    from synapse.server import HomeServer


class LocalDmMailboxResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/mailbox"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        mailbox = await self._local_dm_handler.get_mailbox(
            user_id=requester.user.to_string(),
            device_id=requester.device_id,
        )
        return 200, mailbox

    async def _upsert_mailbox(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        body = parse_json_object_from_request(request)

        mailbox_id = body.get("mailbox_id")
        key_bundle = body.get("key_bundle")
        fallback_key_bundle = body.get("fallback_key_bundle")
        replaces_mailbox_id = body.get("replaces_mailbox_id")
        if not isinstance(mailbox_id, str) or not mailbox_id:
            raise SynapseError(400, "mailbox_id must be a non-empty string")
        if not isinstance(key_bundle, dict):
            raise SynapseError(400, "key_bundle must be an object")
        if replaces_mailbox_id is not None and not isinstance(replaces_mailbox_id, str):
            raise SynapseError(400, "replaces_mailbox_id must be a string")

        return 200, await self._local_dm_handler.set_mailbox(
            user_id=requester.user.to_string(),
            device_id=requester.device_id,
            mailbox_id=mailbox_id,
            key_bundle=key_bundle,
            fallback_key_bundle=(
                fallback_key_bundle if isinstance(fallback_key_bundle, dict) else None
            ),
            replaces_mailbox_id=replaces_mailbox_id,
        )

    async def _async_render_POST(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        return await self._upsert_mailbox(request)

    async def _async_render_PUT(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        return await self._upsert_mailbox(request)


class LocalDmMailboxLookupResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/mailbox_lookup"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        await self._auth.get_user_by_req(request)
        user_id = parse_string(request, "user_id", required=True)
        mailboxes = await self._local_dm_handler.lookup_mailboxes(user_id)
        return 200, {"mailboxes": mailboxes}


class LocalDmSendResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/send"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_POST(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        body = parse_json_object_from_request(request)

        recipient_mailbox_id = body.get("recipient_mailbox_id")
        envelope_ciphertext = body.get("envelope_ciphertext")
        padded_size_bucket = body.get("padded_size_bucket")
        expires_in_ms = body.get("expires_in_ms")

        if not isinstance(recipient_mailbox_id, str) or not recipient_mailbox_id:
            raise SynapseError(400, "recipient_mailbox_id must be a non-empty string")
        if not isinstance(envelope_ciphertext, str) or not envelope_ciphertext:
            raise SynapseError(400, "envelope_ciphertext must be a non-empty string")
        if padded_size_bucket is not None and not isinstance(padded_size_bucket, int):
            raise SynapseError(400, "padded_size_bucket must be an integer")
        if expires_in_ms is not None and not isinstance(expires_in_ms, int):
            raise SynapseError(400, "expires_in_ms must be an integer")

        result = await self._local_dm_handler.send_sealed_message(
            recipient_mailbox_id=recipient_mailbox_id,
            envelope_ciphertext=envelope_ciphertext,
            padded_size_bucket=padded_size_bucket,
            expires_in_ms=expires_in_ms,
        )
        return 200, result


class LocalDmSyncResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/sync"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        from_cursor = parse_integer(request, "from", default=0)
        limit = parse_integer(request, "limit", default=100)
        return 200, await self._local_dm_handler.sync(
            user_id=requester.user.to_string(),
            device_id=requester.device_id,
            from_stream_id=from_cursor,
            limit=min(limit, 500),
        )


class LocalDmAckResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/ack"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_POST(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        body = parse_json_object_from_request(request)
        cursors = body.get("cursors", body.get("stream_ids"))
        if not isinstance(cursors, list) or not all(isinstance(cursor, int) for cursor in cursors):
            raise SynapseError(400, "cursors must be a list of integers")

        deleted = await self._local_dm_handler.acknowledge(
            user_id=requester.user.to_string(),
            device_id=requester.device_id,
            stream_ids=cursors,
        )
        return 200, {"deleted_count": deleted}
