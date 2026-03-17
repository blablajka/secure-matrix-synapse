#
# This file is licensed under the Affero General Public License (AGPL) version 3.
#

import urllib.parse
from io import BytesIO
from typing import TYPE_CHECKING, Any

from synapse.api.errors import HttpResponseException, SynapseError
from synapse.http.server import DirectServeJsonResource, respond_with_json
from synapse.http.servlet import parse_integer, parse_json_object_from_request, parse_string
from synapse.http.site import SynapseRequest
from synapse.types import JsonDict

if TYPE_CHECKING:
    from synapse.server import HomeServer


class _TenorBaseResource(DirectServeJsonResource):
    _TENOR_BASE_URL = "https://tenor.googleapis.com/v2"
    _TENOR_CLIENT_KEY = "element_x_android_local"
    _TENOR_API_KEY = "LIVDSRZULELA"

    def __init__(self, hs: "HomeServer"):
        super().__init__(clock=hs.get_clock())
        self._auth = hs.get_auth()
        self._http_client = hs.get_proxied_blocklisted_http_client()
        self._media_repo = hs.get_media_repository()
        self._public_baseurl = hs.config.server.public_baseurl.rstrip("/")

    def _request_kind(self, request: SynapseRequest) -> str:
        kind = parse_string(request, "kind", default="gif")
        if kind not in {"gif", "sticker"}:
            raise SynapseError(400, "kind must be either 'gif' or 'sticker'")
        return kind

    def _make_tenor_url(
        self,
        *,
        endpoint: str,
        kind: str,
        limit: int,
        query: str | None = None,
    ) -> str:
        params = {
            "key": self._TENOR_API_KEY,
            "client_key": self._TENOR_CLIENT_KEY,
            "media_filter": "tinygif,gif,tinywebp,webp",
            "limit": str(limit),
            "contentfilter": "medium",
            "country": "US",
            "locale": "en_US",
        }
        if kind == "sticker":
            params["searchfilter"] = "sticker,-static"
        if query:
            params["q"] = query
        return f"{self._TENOR_BASE_URL}/{endpoint}?{urllib.parse.urlencode(params)}"

    def _build_proxy_url(self, remote_url: str) -> str:
        encoded = urllib.parse.urlencode({"url": remote_url})
        return f"{self._public_baseurl}{TenorProxyResource.PATH}?{encoded}"

    def _serialize_items(self, payload: dict[str, Any], kind: str) -> list[JsonDict]:
        results = payload.get("results", [])
        items: list[JsonDict] = []
        for item in results:
            if not isinstance(item, dict):
                continue
            media_formats = item.get("media_formats")
            if not isinstance(media_formats, dict):
                continue
            if kind == "sticker":
                preview = media_formats.get("tinywebp") or media_formats.get("tinygif")
                full = media_formats.get("webp") or media_formats.get("gif")
            else:
                preview = media_formats.get("tinygif") or media_formats.get("tinywebp")
                full = media_formats.get("gif") or media_formats.get("webp")
            preview_url = preview.get("url") if isinstance(preview, dict) else None
            media_url = full.get("url") if isinstance(full, dict) else None
            if not isinstance(preview_url, str) or not isinstance(media_url, str):
                continue
            items.append(
                {
                    "id": item.get("id"),
                    "title": item.get("content_description") or "",
                    "kind": kind,
                    "preview_url": self._build_proxy_url(preview_url),
                    "media_url": media_url,
                }
            )
        return items


class TenorTrendingResource(_TenorBaseResource):
    PATH = "/_synapse/client/localmedia/tenor/trending"

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        await self._auth.get_user_by_req(request)
        kind = self._request_kind(request)
        limit = min(parse_integer(request, "limit", default=24), 50)
        payload = await self._http_client.get_json(
            self._make_tenor_url(endpoint="featured", kind=kind, limit=limit)
        )
        return 200, {"items": self._serialize_items(payload, kind)}


class TenorSearchResource(_TenorBaseResource):
    PATH = "/_synapse/client/localmedia/tenor/search"

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        await self._auth.get_user_by_req(request)
        kind = self._request_kind(request)
        query = parse_string(request, "q", required=True)
        limit = min(parse_integer(request, "limit", default=24), 50)
        payload = await self._http_client.get_json(
            self._make_tenor_url(
                endpoint="search",
                kind=kind,
                limit=limit,
                query=query,
            )
        )
        return 200, {"items": self._serialize_items(payload, kind)}


class TenorImportResource(_TenorBaseResource):
    PATH = "/_synapse/client/localmedia/tenor/import"

    async def _async_render_POST(self, request: SynapseRequest) -> tuple[int, JsonDict]:
        requester = await self._auth.get_user_by_req(request)
        body = parse_json_object_from_request(request)

        media_url = body.get("media_url")
        title = body.get("title") or "tenor"
        if not isinstance(media_url, str) or not media_url:
            raise SynapseError(400, "media_url must be a non-empty string")
        if not isinstance(title, str):
            raise SynapseError(400, "title must be a string")

        output = BytesIO()
        length, headers, _uri, _code = await self._http_client.get_file(
            media_url,
            output,
            max_size=self._media_repo.max_upload_size,
        )
        content_type = "application/octet-stream"
        if b"Content-Type" in headers and headers[b"Content-Type"]:
            content_type = headers[b"Content-Type"][0].decode("ascii", "replace")

        output.seek(0)
        content_uri = await self._media_repo.create_or_update_content(
            content_type,
            title,
            output,
            length,
            requester.user,
        )
        content_uri_str = str(content_uri)
        server_and_media = content_uri_str.removeprefix("mxc://")
        server_name, media_id = server_and_media.split("/", 1)
        download_name = urllib.parse.quote(title, safe="")
        return 200, {
            "content_uri": content_uri_str,
            "download_url": (
                f"{self._public_baseurl}/_matrix/client/v1/media/download/"
                f"{server_name}/{media_id}/{download_name}"
            ),
            "mime_type": content_type,
        }


class TenorProxyResource(_TenorBaseResource):
    PATH = "/_synapse/client/localmedia/tenor/proxy"

    async def _async_render_GET(self, request: SynapseRequest) -> tuple[int, JsonDict] | None:
        await self._auth.get_user_by_req(request)
        remote_url = parse_string(request, "url", required=True)
        output = BytesIO()
        try:
            length, headers, _uri, _code = await self._http_client.get_file(
                remote_url,
                output,
                max_size=self._media_repo.max_upload_size,
            )
        except HttpResponseException as e:
            respond_with_json(
                request,
                502,
                {"error": str(e)},
                send_cors=True,
            )
            return None

        content_type = headers.get(b"Content-Type", [b"application/octet-stream"])[0]
        request.setHeader(b"Content-Type", content_type)
        request.setHeader(b"Content-Length", str(length).encode("ascii"))
        request.setHeader(b"Cache-Control", b"private, max-age=3600")
        request.write(output.getvalue())
        request.finish()
        return None
