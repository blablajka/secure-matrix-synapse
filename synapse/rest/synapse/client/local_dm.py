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
        mailbox = await self._local_dm_handler.get_mailbox(requester.user.to_string())
        return 200, mailbox

    async def _async_render_POST(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        body = parse_json_object_from_request(request)

        mailbox_id = body.get("mailbox_id")
        key_bundle = body.get("key_bundle")
        fallback_key_bundle = body.get("fallback_key_bundle")
        if not isinstance(mailbox_id, str) or not mailbox_id:
            raise SynapseError(400, "mailbox_id must be a non-empty string")
        if not isinstance(key_bundle, dict):
            raise SynapseError(400, "key_bundle must be an object")

        await self._local_dm_handler.set_mailbox(
            user_id=requester.user.to_string(),
            mailbox_id=mailbox_id,
            key_bundle=key_bundle,
            fallback_key_bundle=(
                fallback_key_bundle if isinstance(fallback_key_bundle, dict) else None
            ),
        )
        return 200, {"mailbox_id": mailbox_id}


class LocalDmMailboxLookupResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/mailbox_lookup"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        await self._auth.get_user_by_req(request)
        user_id = parse_string(request, "user_id", required=True)
        mailbox = await self._local_dm_handler.get_mailbox(user_id)
        return 200, mailbox


class LocalDmSendResource(DirectServeJsonResource):
    PATH = "/_synapse/client/localdm/send"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._local_dm_handler = hs.get_local_dm_handler()

    async def _async_render_POST(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        body = parse_json_object_from_request(request)

        recipient_user_id = body.get("recipient_user_id")
        conversation_token = body.get("conversation_token")
        envelope_ciphertext = body.get("envelope_ciphertext")
        content_type = body.get("content_type", "application/octet-stream")
        padded_length = body.get("padded_length")
        expires_in_ms = body.get("expires_in_ms")
        is_noise = body.get("is_noise", False)

        if not isinstance(recipient_user_id, str) or not recipient_user_id:
            raise SynapseError(400, "recipient_user_id must be a non-empty string")
        if not isinstance(conversation_token, str) or not conversation_token:
            raise SynapseError(400, "conversation_token must be a non-empty string")
        if not isinstance(envelope_ciphertext, str) or not envelope_ciphertext:
            raise SynapseError(400, "envelope_ciphertext must be a non-empty string")
        if not isinstance(content_type, str):
            raise SynapseError(400, "content_type must be a string")
        if padded_length is not None and not isinstance(padded_length, int):
            raise SynapseError(400, "padded_length must be an integer")
        if expires_in_ms is not None and not isinstance(expires_in_ms, int):
            raise SynapseError(400, "expires_in_ms must be an integer")
        if not isinstance(is_noise, bool):
            raise SynapseError(400, "is_noise must be a boolean")

        result = await self._local_dm_handler.send_sealed_message(
            sender_user_id=requester.user.to_string(),
            recipient_user_id=recipient_user_id,
            conversation_token=conversation_token,
            envelope_ciphertext=envelope_ciphertext,
            content_type=content_type,
            padded_length=padded_length,
            expires_in_ms=expires_in_ms,
            is_noise=is_noise,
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
        from_stream_id = parse_integer(request, "from", default=0)
        limit = parse_integer(request, "limit", default=100)
        return 200, await self._local_dm_handler.sync(
            user_id=requester.user.to_string(),
            from_stream_id=from_stream_id,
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
        stream_ids = body.get("stream_ids")
        if not isinstance(stream_ids, list) or not all(
            isinstance(stream_id, int) for stream_id in stream_ids
        ):
            raise SynapseError(400, "stream_ids must be a list of integers")

        deleted = await self._local_dm_handler.acknowledge(
            user_id=requester.user.to_string(),
            stream_ids=stream_ids,
        )
        return 200, {"deleted": deleted}
