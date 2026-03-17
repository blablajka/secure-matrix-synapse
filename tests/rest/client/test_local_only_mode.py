#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

from http import HTTPStatus
from unittest.mock import AsyncMock, Mock

from twisted.internet.testing import MemoryReactor

import synapse.rest.admin
from synapse.api.constants import EduTypes, ReceiptTypes
from synapse.handlers.presence import PresenceHandler
from synapse.rest.client import (
    account,
    login,
    presence,
    pusher,
    receipts,
    register,
    room,
    sync,
    thirdparty,
    versions,
)
from synapse.server import HomeServer
from synapse.types import JsonDict, UserID
from synapse.util.clock import Clock

from tests import unittest
from tests.unittest import override_config


class LocalOnlyModePresenceTestCase(unittest.HomeserverTestCase):
    user_id = "@sid:red"
    user = UserID.from_string(user_id)
    servlets = [presence.register_servlets]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        self.presence_handler = Mock(spec=PresenceHandler)
        self.presence_handler.set_state = AsyncMock(return_value=None)
        return self.setup_test_homeserver(
            "red",
            federation_client=Mock(),
            presence_handler=self.presence_handler,
        )

    @override_config({"local_only_mode": True})
    def test_put_presence_is_noop(self) -> None:
        channel = self.make_request(
            "PUT",
            f"/presence/{self.user_id}/status",
            {"presence": "online", "status_msg": "hello"},
        )

        self.assertEqual(channel.code, HTTPStatus.OK)
        self.assertEqual(self.presence_handler.set_state.call_count, 0)


class LocalOnlyModeTypingTestCase(unittest.HomeserverTestCase):
    user_id = "@sid:red"
    user = UserID.from_string(user_id)
    servlets = [room.register_servlets]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        hs = self.setup_test_homeserver("red")
        self.event_source = hs.get_event_sources().sources.typing
        return hs

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.room_id = self.helper.create_room_as(self.user_id)
        self.helper.join(self.room_id, user="@jim:red")

    @override_config({"local_only_mode": True})
    def test_put_typing_is_noop(self) -> None:
        channel = self.make_request(
            "PUT",
            f"/rooms/{self.room_id}/typing/{self.user_id}",
            {"typing": True, "timeout": 30000},
        )

        self.assertEqual(channel.code, HTTPStatus.OK)
        self.assertEqual(self.event_source.get_current_key(), 0)


class LocalOnlyModeReceiptsTestCase(unittest.HomeserverTestCase):
    servlets = [
        login.register_servlets,
        receipts.register_servlets,
        synapse.rest.admin.register_servlets,
        room.register_servlets,
        sync.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.sync_url = "/sync?since=%s"
        self.next_batch = "s0"

        self.user_id = self.register_user("kermit", "monkey")
        self.tok = self.login("kermit", "monkey")
        self.room_id = self.helper.create_room_as(self.user_id, tok=self.tok)

        self.user2 = self.register_user("kermit2", "monkey")
        self.tok2 = self.login("kermit2", "monkey")
        self.helper.join(room=self.room_id, user=self.user2, tok=self.tok2)

    @override_config({"local_only_mode": True})
    def test_public_receipt_is_forced_private(self) -> None:
        res = self.helper.send(self.room_id, body="hello", tok=self.tok)

        channel = self.make_request(
            "POST",
            f"/rooms/{self.room_id}/receipt/{ReceiptTypes.READ}/{res['event_id']}",
            {},
            access_token=self.tok2,
        )

        self.assertEqual(channel.code, HTTPStatus.OK)
        self.assertIsNone(self._get_public_read_receipt())

    def _get_public_read_receipt(self) -> JsonDict | None:
        def is_read_receipt(event: JsonDict) -> bool:
            return event["type"] == EduTypes.RECEIPT

        channel = self.make_request(
            "GET",
            self.sync_url % self.next_batch,
            access_token=self.tok,
        )
        self.assertEqual(channel.code, HTTPStatus.OK)
        self.next_batch = channel.json_body["next_batch"]

        if channel.json_body.get("rooms") is None:
            return None

        ephemeral_events = channel.json_body["rooms"]["join"][self.room_id][
            "ephemeral"
        ]["events"]
        return next(filter(is_read_receipt, ephemeral_events), None)


class LocalOnlyModePusherTestCase(unittest.HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets,
        login.register_servlets,
        pusher.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("alice", "wonderland")
        self.tok = self.login("alice", "wonderland")

    @override_config({"local_only_mode": True})
    def test_get_pushers_returns_empty(self) -> None:
        channel = self.make_request("GET", "/pushers", access_token=self.tok)

        self.assertEqual(channel.code, HTTPStatus.OK)
        self.assertEqual(channel.json_body, {"pushers": []})

    @override_config({"local_only_mode": True})
    def test_set_pushers_is_forbidden(self) -> None:
        channel = self.make_request(
            "POST",
            "/pushers/set",
            {
                "kind": "http",
                "app_id": "m.http",
                "app_display_name": "HTTP Push Notifications",
                "device_display_name": "pushy push",
                "pushkey": "a@example.com",
                "lang": "en",
                "data": {"url": "http://example.com/_matrix/push/v1/notify"},
            },
            access_token=self.tok,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")


class LocalOnlyModeRemoteRoomBlockTestCase(unittest.HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("neo", "matrix")
        self.tok = self.login("neo", "matrix")

    @override_config({"local_only_mode": True})
    def test_remote_public_rooms_lookup_is_forbidden(self) -> None:
        channel = self.make_request(
            "GET",
            "/publicRooms?server=remote.example",
            access_token=self.tok,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")

    @override_config({"local_only_mode": True})
    def test_remote_join_is_forbidden(self) -> None:
        channel = self.make_request(
            "POST",
            "/join/%23remote-room%3Aremote.example",
            {},
            access_token=self.tok,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")

    @override_config({"local_only_mode": True})
    def test_room_hierarchy_is_forbidden(self) -> None:
        channel = self.make_request(
            "GET",
            f"/_matrix/client/v1/rooms/{self.room_id if hasattr(self, 'room_id') else '!missing:red'}/hierarchy",
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")

    @override_config(
        {"local_only_mode": True, "experimental_features": {"msc3266_enabled": True}}
    )
    def test_room_summary_is_forbidden(self) -> None:
        channel = self.make_request(
            "GET",
            "/_matrix/client/unstable/im.nheko.summary/summary/%23remote-room%3Aremote.example",
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")


class LocalOnlyModeThirdPartyBlockTestCase(unittest.HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets,
        login.register_servlets,
        thirdparty.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("switch", "operator")
        self.tok = self.login("switch", "operator")

    @override_config({"local_only_mode": True})
    def test_thirdparty_protocols_are_forbidden(self) -> None:
        channel = self.make_request(
            "GET",
            "/thirdparty/protocols",
            access_token=self.tok,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")


class LocalOnlyModeThreepidBlockTestCase(unittest.HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets,
        login.register_servlets,
        account.register_servlets,
        register.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("tank", "matrix")
        self.tok = self.login("tank", "matrix")

    @override_config({"local_only_mode": True})
    def test_account_threepid_request_token_is_forbidden(self) -> None:
        channel = self.make_request(
            "POST",
            "/account/3pid/email/requestToken",
            {
                "client_secret": "hunter2",
                "email": "tank@example.com",
                "send_attempt": 1,
            },
            access_token=self.tok,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")


class LocalOnlyModeThreepidInviteBlockTestCase(unittest.HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets,
        login.register_servlets,
        room.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        config["experimental_features"] = {"msc3266_enabled": True}
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("morpheus", "matrix")
        self.tok = self.login("morpheus", "matrix")
        self.room_id = self.helper.create_room_as(self.user_id, tok=self.tok)

    @override_config({"local_only_mode": True})
    def test_threepid_room_invite_is_forbidden(self) -> None:
        channel = self.make_request(
            "POST",
            f"/rooms/{self.room_id}/invite",
            {
                "medium": "email",
                "address": "trinity@example.com",
                "id_server": "identity.example.com",
                "id_access_token": "opaque-token",
            },
            access_token=self.tok,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")


class LocalOnlyModeAccountStatusBlockTestCase(unittest.HomeserverTestCase):
    servlets = [
        synapse.rest.admin.register_servlets,
        login.register_servlets,
        account.register_servlets,
    ]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        config = self.default_config()
        config["enable_media_repo"] = False
        config["experimental_features"] = {"msc3720_enabled": True}
        return self.setup_test_homeserver(config=config)

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("oracle", "matrix")
        self.tok = self.login("oracle", "matrix")

    @override_config(
        {"local_only_mode": True, "experimental_features": {"msc3720_enabled": True}}
    )
    def test_account_status_is_forbidden(self) -> None:
        channel = self.make_request(
            "POST",
            "/_matrix/client/unstable/org.matrix.msc3720/account_status",
            {"user_ids": ["@neo:red"]},
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")


class LocalOnlyModeVersionsTestCase(unittest.HomeserverTestCase):
    servlets = [versions.register_servlets, register.register_servlets]

    @override_config({"local_only_mode": True})
    def test_versions_advertises_local_only_features(self) -> None:
        channel = self.make_request(
            "GET",
            "/_matrix/client/versions",
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK, channel.text_body)
        unstable = channel.json_body["unstable_features"]
        self.assertTrue(unstable["io.element.local_only_mode"])
        self.assertTrue(unstable["io.element.localdm"])
        self.assertTrue(unstable["io.element.localmedia.tenor_tokens_only"])

    @override_config({"local_only_mode": True})
    def test_register_threepid_request_token_is_forbidden(self) -> None:
        channel = self.make_request(
            "POST",
            "/register/msisdn/requestToken",
            {
                "client_secret": "hunter2",
                "country": "US",
                "phone_number": "5551231234",
                "send_attempt": 1,
            },
        )

        self.assertEqual(channel.code, HTTPStatus.FORBIDDEN, channel.text_body)
        self.assertEqual(channel.json_body["errcode"], "M_FORBIDDEN")
