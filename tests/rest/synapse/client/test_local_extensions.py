#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

from http import HTTPStatus
from io import BytesIO
from unittest.mock import AsyncMock, Mock
from urllib.parse import urlencode

from twisted.internet.testing import MemoryReactor
from twisted.web.resource import Resource

from synapse.rest import admin
from synapse.rest.client import login
from synapse.rest.synapse.client import build_synapse_client_resource_tree
from synapse.server import HomeServer
from synapse.types import JsonDict
from synapse.util.clock import Clock

from tests import unittest


class LocalDmResourceTests(unittest.HomeserverTestCase):
    servlets = [admin.register_servlets, login.register_servlets]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        self.http_client = Mock()
        self.http_client.get_json = AsyncMock(return_value={"results": []})
        self.http_client.get_file = AsyncMock()

        self.media_repo = Mock()
        self.media_repo.max_upload_size = 1024 * 1024
        self.media_repo.create_or_update_content = AsyncMock(
            return_value="mxc://test/unused"
        )

        config = self.default_config()
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(
            config=config,
            media_repository=self.media_repo,
            proxied_blocklisted_http_client=self.http_client,
        )

    def create_resource_dict(self) -> dict[str, Resource]:
        resources = super().create_resource_dict()
        resources.update(build_synapse_client_resource_tree(self.hs))
        return resources

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.alice = self.register_user("alice", "secret")
        self.alice_tok = self.login("alice", "secret")
        self.bob = self.register_user("bob", "secret")
        self.bob_tok = self.login("bob", "secret")

    def test_mailbox_set_and_lookup(self) -> None:
        channel = self.make_request(
            "PUT",
            "/_synapse/client/localdm/mailbox",
            {
                "mailbox_id": "mailbox-alice",
                "key_bundle": {"curve25519": "alice-key"},
                "fallback_key_bundle": {"curve25519": "alice-fallback"},
            },
            access_token=self.alice_tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK, channel.text_body)
        self.assertEqual(channel.json_body["mailbox_id"], "mailbox-alice")
        self.assertEqual(channel.json_body["state"], "active")
        self.assertEqual(channel.json_body["key_version"], 1)

        current_mailbox_channel = self.make_request(
            "GET",
            "/_synapse/client/localdm/mailbox",
            access_token=self.alice_tok,
            shorthand=False,
        )

        self.assertEqual(
            current_mailbox_channel.code,
            HTTPStatus.OK,
            current_mailbox_channel.text_body,
        )
        self.assertEqual(current_mailbox_channel.json_body["mailbox_id"], "mailbox-alice")

        channel = self.make_request(
            "GET",
            f"/_synapse/client/localdm/mailbox_lookup?user_id={self.alice}",
            access_token=self.bob_tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK, channel.text_body)
        self.assertEqual(len(channel.json_body["mailboxes"]), 1)
        self.assertEqual(channel.json_body["mailboxes"][0]["mailbox_id"], "mailbox-alice")
        self.assertEqual(
            channel.json_body["mailboxes"][0]["key_bundle"], {"curve25519": "alice-key"}
        )
        self.assertEqual(
            channel.json_body["mailboxes"][0]["fallback_key_bundle"],
            {"curve25519": "alice-fallback"},
        )

    def test_send_sync_ack_roundtrip(self) -> None:
        self.make_request(
            "PUT",
            "/_synapse/client/localdm/mailbox",
            {
                "mailbox_id": "mailbox-bob",
                "key_bundle": {"curve25519": "bob-key"},
            },
            access_token=self.bob_tok,
            shorthand=False,
        )

        send_channel = self.make_request(
            "POST",
            "/_synapse/client/localdm/send",
            {
                "recipient_mailbox_id": "mailbox-bob",
                "envelope_ciphertext": "opaque-envelope",
                "padded_size_bucket": 32,
            },
            access_token=self.alice_tok,
            shorthand=False,
        )

        self.assertEqual(send_channel.code, HTTPStatus.OK, send_channel.text_body)
        stream_id = send_channel.json_body["cursor"]
        sent_at = self.hs.get_clock().time_msec()

        row = self.get_success(
            self.hs.get_datastores().main.db_pool.simple_select_one(
                table="local_dm_envelopes",
                keyvalues={"stream_id": stream_id},
                retcols=(
                    "recipient_mailbox_id",
                    "available_after_ts",
                    "padded_size_bucket",
                ),
                desc="get_local_dm_envelope_for_test",
            )
        )
        recipient_mailbox_id, available_after_ts, padded_size_bucket = row
        self.assertEqual(recipient_mailbox_id, "mailbox-bob")
        self.assertEqual(padded_size_bucket, 32)
        self.assertLessEqual(available_after_ts - sent_at, 150)
        self.assertGreaterEqual(available_after_ts - sent_at, 0)

        self.reactor.advance(1)

        sync_channel = self.make_request(
            "GET",
            "/_synapse/client/localdm/sync?from=0&limit=10",
            access_token=self.bob_tok,
            shorthand=False,
        )

        self.assertEqual(sync_channel.code, HTTPStatus.OK, sync_channel.text_body)
        self.assertEqual(len(sync_channel.json_body["envelopes"]), 1)
        self.assertEqual(
            sync_channel.json_body["envelopes"][0]["envelope_ciphertext"],
            "opaque-envelope",
        )
        self.assertEqual(sync_channel.json_body["envelopes"][0]["cursor"], stream_id)
        self.assertEqual(
            sync_channel.json_body["envelopes"][0]["padded_size_bucket"], 32
        )
        self.assertNotIn("recipient_mailbox_id", sync_channel.json_body["envelopes"][0])
        self.assertNotIn("conversation_token", sync_channel.json_body["envelopes"][0])

        ack_channel = self.make_request(
            "POST",
            "/_synapse/client/localdm/ack",
            {"cursors": [stream_id]},
            access_token=self.bob_tok,
            shorthand=False,
        )

        self.assertEqual(ack_channel.code, HTTPStatus.OK, ack_channel.text_body)
        self.assertEqual(ack_channel.json_body, {"deleted_count": 1})

        sync_channel = self.make_request(
            "GET",
            "/_synapse/client/localdm/sync?from=0&limit=10",
            access_token=self.bob_tok,
            shorthand=False,
        )
        self.assertEqual(sync_channel.code, HTTPStatus.OK, sync_channel.text_body)
        self.assertEqual(sync_channel.json_body["envelopes"], [])

    def test_remote_recipient_is_rejected(self) -> None:
        channel = self.make_request(
            "POST",
            "/_synapse/client/localdm/send",
            {
                "recipient_mailbox_id": "mailbox-remote",
                "envelope_ciphertext": "opaque-envelope",
            },
            access_token=self.alice_tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.NOT_FOUND)

    def test_local_dm_schema_does_not_store_noise_marker(self) -> None:
        def get_columns(txn: object) -> list[str]:
            txn.execute("PRAGMA table_info(local_dm_envelopes)")
            return [row[1] for row in txn]

        columns = self.get_success(
            self.hs.get_datastores().main.db_pool.runInteraction(
                "local_dm_table_info",
                get_columns,
            )
        )

        self.assertNotIn("is_noise", columns)
        self.assertNotIn("recipient_user_id", columns)
        self.assertNotIn("conversation_token", columns)
        self.assertNotIn("content_type", columns)
        self.assertIn("padded_size_bucket", columns)

    def test_expired_envelope_is_not_returned(self) -> None:
        self.make_request(
            "PUT",
            "/_synapse/client/localdm/mailbox",
            {
                "mailbox_id": "mailbox-bob",
                "key_bundle": {"curve25519": "bob-key"},
            },
            access_token=self.bob_tok,
            shorthand=False,
        )

        send_channel = self.make_request(
            "POST",
            "/_synapse/client/localdm/send",
            {
                "recipient_mailbox_id": "mailbox-bob",
                "envelope_ciphertext": "opaque-envelope",
                "expires_in_ms": 1,
            },
            access_token=self.alice_tok,
            shorthand=False,
        )

        self.assertEqual(send_channel.code, HTTPStatus.OK, send_channel.text_body)
        self.reactor.advance(1)

        sync_channel = self.make_request(
            "GET",
            "/_synapse/client/localdm/sync?from=0&limit=10",
            access_token=self.bob_tok,
            shorthand=False,
        )

        self.assertEqual(sync_channel.code, HTTPStatus.OK, sync_channel.text_body)
        self.assertEqual(sync_channel.json_body["envelopes"], [])


class LocalTenorResourceTests(unittest.HomeserverTestCase):
    servlets = [admin.register_servlets, login.register_servlets]

    def make_homeserver(self, reactor: MemoryReactor, clock: Clock) -> HomeServer:
        self.http_client = Mock()
        self.http_client.get_json = AsyncMock()
        self.http_client.get_file = AsyncMock()

        self.media_repo = Mock()
        self.media_repo.max_upload_size = 1024 * 1024
        self.media_repo.create_or_update_content = AsyncMock(
            return_value="mxc://test/mediaid"
        )

        config = self.default_config()
        config["public_baseurl"] = "https://chat.test/"
        config["enable_media_repo"] = False
        return self.setup_test_homeserver(
            config=config,
            proxied_blocklisted_http_client=self.http_client,
            media_repository=self.media_repo,
        )

    def create_resource_dict(self) -> dict[str, Resource]:
        resources = super().create_resource_dict()
        resources.update(build_synapse_client_resource_tree(self.hs))
        return resources

    def prepare(self, reactor: MemoryReactor, clock: Clock, hs: HomeServer) -> None:
        self.user_id = self.register_user("trinity", "zion")
        self.tok = self.login("trinity", "zion")

    def test_search_rewrites_preview_urls(self) -> None:
        self.http_client.get_json.return_value = {
            "results": [
                {
                    "id": "tenor-1",
                    "content_description": "wave",
                    "media_formats": {
                        "tinywebp": {"url": "https://media.tenor.com/preview.webp"},
                        "webp": {"url": "https://media.tenor.com/full.webp"},
                    },
                }
            ]
        }

        channel = self.make_request(
            "GET",
            "/_synapse/client/localmedia/tenor/search?q=hello&kind=sticker",
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK, channel.text_body)
        self.assertEqual(channel.json_body["items"][0]["kind"], "sticker")
        preview_url = channel.json_body["items"][0]["preview_url"]
        self.assertTrue(
            preview_url.startswith(
                "https://chat.test/_synapse/client/localmedia/tenor/proxy?token="
            )
        )
        self.assertNotIn("media.tenor.com", preview_url)
        self.assertNotIn("url=", preview_url)
        self.assertNotIn(
            "https://media.tenor.com/full.webp",
            channel.json_body["items"][0]["media_url"],
        )
        awaited_url = self.http_client.get_json.await_args.args[0]
        self.assertIn("searchfilter=sticker%2C-static", awaited_url)
        self.assertIn("q=hello", awaited_url)

    def test_search_skips_non_tenor_media(self) -> None:
        self.http_client.get_json.return_value = {
            "results": [
                {
                    "id": "tenor-1",
                    "content_description": "wave",
                    "media_formats": {
                        "tinygif": {"url": "https://example.com/preview.gif"},
                        "gif": {"url": "https://example.com/full.gif"},
                    },
                }
            ]
        }

        channel = self.make_request(
            "GET",
            "/_synapse/client/localmedia/tenor/search?q=hello&kind=gif",
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK, channel.text_body)
        self.assertEqual(channel.json_body["items"], [])

    def test_import_rehosts_media(self) -> None:
        async def get_file(
            url: str,
            output_stream: BytesIO,
            max_size: int | None = None,
        ) -> tuple[int, dict[bytes, list[bytes]], str, int]:
            output_stream.write(b"gif-bytes")
            return (
                len(b"gif-bytes"),
                {b"Content-Type": [b"image/gif"]},
                url,
                200,
            )

        self.http_client.get_file.side_effect = get_file

        channel = self.make_request(
            "POST",
            "/_synapse/client/localmedia/tenor/import",
            {
                "media_token": self._signed_media_token("https://media.tenor.com/full.gif"),
                "title": "hello.gif",
            },
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK, channel.text_body)
        self.assertEqual(channel.json_body["content_uri"], "mxc://test/mediaid")
        self.assertEqual(channel.json_body["mime_type"], "image/gif")
        self.assertEqual(
            channel.json_body["download_url"],
            "https://chat.test/_matrix/client/v1/media/download/test/mediaid/hello.gif",
        )
        self.assertEqual(
            self.http_client.get_file.await_args.args[0],
            "https://media.tenor.com/full.gif",
        )
        self.media_repo.create_or_update_content.assert_awaited_once()

    def test_import_accepts_signed_media_token(self) -> None:
        async def get_file(
            url: str,
            output_stream: BytesIO,
            max_size: int | None = None,
        ) -> tuple[int, dict[bytes, list[bytes]], str, int]:
            output_stream.write(b"gif-bytes")
            return (
                len(b"gif-bytes"),
                {b"Content-Type": [b"image/gif"]},
                url,
                200,
            )

        self.http_client.get_json.return_value = {
            "results": [
                {
                    "id": "tenor-1",
                    "content_description": "wave",
                    "media_formats": {
                        "tinygif": {"url": "https://media.tenor.com/preview.gif"},
                        "gif": {"url": "https://media.tenor.com/full.gif"},
                    },
                }
            ]
        }
        self.http_client.get_file.side_effect = get_file

        search_channel = self.make_request(
            "GET",
            "/_synapse/client/localmedia/tenor/search?q=hello&kind=gif",
            access_token=self.tok,
            shorthand=False,
        )
        self.assertEqual(search_channel.code, HTTPStatus.OK, search_channel.text_body)
        media_reference = search_channel.json_body["items"][0]["media_url"]

        import_channel = self.make_request(
            "POST",
            "/_synapse/client/localmedia/tenor/import",
            {
                "media_token": media_reference,
                "title": "hello.gif",
            },
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(import_channel.code, HTTPStatus.OK, import_channel.text_body)
        self.assertEqual(
            self.http_client.get_file.await_args.args[0],
            "https://media.tenor.com/full.gif",
        )

    def test_import_rejects_non_tenor_media_url(self) -> None:
        channel = self.make_request(
            "POST",
            "/_synapse/client/localmedia/tenor/import",
            {
                "media_token": "https://example.com/not-tenor.gif",
                "title": "hello.gif",
            },
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.BAD_REQUEST, channel.text_body)

    def test_proxy_streams_remote_preview(self) -> None:
        async def get_file(
            url: str,
            output_stream: BytesIO,
            max_size: int | None = None,
        ) -> tuple[int, dict[bytes, list[bytes]], str, int]:
            output_stream.write(b"preview-bytes")
            return (
                len(b"preview-bytes"),
                {b"Content-Type": [b"image/webp"]},
                url,
                200,
            )

        self.http_client.get_file.side_effect = get_file

        channel = self.make_request(
            "GET",
            "/_synapse/client/localmedia/tenor/proxy?"
            + urlencode(
                {"token": self._signed_media_token("https://media.tenor.com/preview.webp")}
            ),
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.OK)
        self.assertEqual(channel.result["body"], b"preview-bytes")
        self.assertEqual(
            channel.headers.getRawHeaders(b"Content-Type"),
            [b"image/webp"],
        )

    def test_proxy_rejects_non_tenor_media_url(self) -> None:
        channel = self.make_request(
            "GET",
            "/_synapse/client/localmedia/tenor/proxy?"
            + urlencode({"token": "https://example.com/preview.webp"}),
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.BAD_REQUEST, channel.text_body)

    def test_proxy_rejects_invalid_media_token(self) -> None:
        channel = self.make_request(
            "GET",
            "/_synapse/client/localmedia/tenor/proxy?token=not-a-real-token",
            access_token=self.tok,
            shorthand=False,
        )

        self.assertEqual(channel.code, HTTPStatus.BAD_REQUEST, channel.text_body)

    def _signed_media_token(self, media_url: str) -> str:
        resource = build_synapse_client_resource_tree(self.hs)[
            "/_synapse/client/localmedia/tenor/search"
        ]
        return resource._encode_media_token(media_url)
