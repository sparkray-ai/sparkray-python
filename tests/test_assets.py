"""Asset library: client.assets.

Every request here goes to a scripted transport; nothing reaches the network. Each behaviour has a
counter-proof next to it, because the failure modes of a list filter or an id check are silent: a
dropped ``favorite=False`` returns the unfiltered library, and an empty id lists the collection
instead of reading one asset.
"""

from __future__ import annotations

import importlib.util
import json
import os
import pathlib
import re
import sys
import tempfile
import unittest
import urllib.parse

# Load straight from the source tree, exactly as test_client.py does, so the tests run before
# `pip install -e .`.
ROOT = pathlib.Path(__file__).parents[1]
MODULE_PATH = ROOT / "src" / "sparkray" / "_client.py"
SPEC = importlib.util.spec_from_file_location("sparkray_assets_under_test", MODULE_PATH)
assert SPEC and SPEC.loader
client_module = importlib.util.module_from_spec(SPEC)
# Registered before execution: dataclasses look the module up by name.
sys.modules[SPEC.name] = client_module
SPEC.loader.exec_module(client_module)

API = client_module.API_BASE_URL + "/api/v1"
UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")


def ok(data: object, headers: dict[str, str] | None = None):
    body = {"code": 200, "msg": "success", "data": data, "request_id": "req_asset"}
    return 200, headers or {}, json.dumps(body).encode()


def failure(status: int, headers: dict[str, str] | None = None, **extra: object):
    body = {"code": status, "msg": "refused by the asset library", "request_id": "req_fail"}
    body.update(extra)
    return status, headers or {}, json.dumps(body).encode()


class Transport:
    """Hands out scripted responses in order and records every request."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def __call__(self, method, url, headers, body, timeout):
        if body is not None and self._is_json(headers):
            body = json.loads(body)
        self.calls.append({"method": method, "url": url, "headers": dict(headers), "body": body})
        if not self.responses:
            raise AssertionError(f"unexpected request: {method} {url}")
        item = self.responses.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    @staticmethod
    def _is_json(headers) -> bool:
        return headers.get("Content-Type") == "application/json"


def make_client(transport, *, max_retries=0, sleeps=None):
    return client_module.SparkRayClient(
        "sk-sr-test_0000",
        transport=transport,
        max_retries=max_retries,
        sleep=(sleeps.append if sleeps is not None else (lambda seconds: None)),
        random_value=lambda: 0.5,
    )


def query(call) -> dict[str, list[str]]:
    return urllib.parse.parse_qs(urllib.parse.urlparse(call["url"]).query)


def path(call) -> str:
    return urllib.parse.urlparse(call["url"]).path


def asset(asset_id: str = "ast_hero", **overrides: object) -> dict[str, object]:
    record: dict[str, object] = {
        "id": asset_id,
        "uri": f"sparkray://a/{asset_id}",
        "name": "Hero portrait",
        "kind": "image",
        "contentType": "image/png",
        "bytes": 1843201,
        "width": 1536,
        "height": 1024,
        "source": "task_output",
        "sourceId": "sr_1",
        "createdAt": "2026-10-11T08:20:11Z",
        "updatedAt": "2026-10-11T08:20:11Z",
        "url": "https://preview.example/private",
        "favorite": False,
        "tags": [],
        "model": "publisher/model/text-to-image",
    }
    record.update(overrides)
    return record


def contract_enum(anchor: str, field: str) -> set[str]:
    """Enum values of ``field`` in the section after ``anchor`` of the pinned contract."""
    text = (ROOT / "contracts" / "openapi.yaml").read_text(encoding="utf-8")
    start = text.index(anchor)
    field_at = text.index(field, start)
    match = re.search(r"enum:\s*\[([^\]]+)\]", text[field_at : field_at + 600])
    assert match, f"no enum for {field!r} after {anchor!r}"
    return {value.strip().strip("'\"") for value in match.group(1).split(",")}


class LibraryV2Tests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.api = Transport([
            ok({"bytes": 12}), ok({"items": [], "nextCursor": "next"}),
            ok({"assets": [{"id": "a"}]}), ok({"prompt": "Sunrise", "costUsd": "0.001"}),
        ])

    def check_calls(self):
        usage, listing, entity, enhance = self.api.calls
        self.assertEqual(path(usage), "/api/v1/assets/usage")
        self.assertEqual(path(listing), "/api/v1/assets/entities")
        self.assertEqual(query(listing), {"cursor": ["a+b"], "kind": ["character"], "limit": ["2"]})
        self.assertEqual(path(entity), "/api/v1/assets/entities/a%2Fb")
        self.assertEqual(path(enhance), "/api/v1/prompts/enhance")
        self.assertEqual(enhance["method"], "POST")
        self.assertEqual(enhance["headers"]["Idempotency-Key"], "key1")
        self.assertEqual(enhance["body"], {
            "prompt": "Sun", "task": "text-to-video", "approach": "expand", "look": "anime",
        })

    def test_sync(self):
        sdk = make_client(self.api)
        self.assertEqual(sdk.get_assets_usage()["bytes"], 12)
        sdk.list_asset_entities(kind="character", cursor="a+b", limit=2)
        self.assertEqual(sdk.get_asset_entity("a/b")["assets"][0]["id"], "a")
        result = sdk.enhance_prompt("Sun", task_type="text-to-video", approach="expand",
                                    look="anime", idempotency_key="key1")
        self.assertEqual(result["costUsd"], "0.001")
        self.check_calls()
        with self.assertRaises(ValueError):
            sdk.get_asset_entity(" ")

    async def test_async(self):
        sdk = client_module.AsyncSparkRayClient(api_key="test", transport=self.api)
        await sdk.get_assets_usage()
        page = await sdk.list_asset_entities(kind="character", cursor="a+b", limit=2)
        self.assertEqual(page["nextCursor"], "next")
        await sdk.get_asset_entity("a/b")
        result = await sdk.enhance_prompt("Sun", task_type="text-to-video", approach="expand",
                                          look="anime", idempotency_key="key1")
        self.assertEqual(result["prompt"], "Sunrise")
        self.check_calls()


class CreateAssetTests(unittest.TestCase):
    def test_create_posts_the_source_and_generates_an_idempotency_key(self):
        transport = Transport([ok(asset()), ok(asset())])
        assets = make_client(transport).assets

        saved = assets.create(source="task_output", task_id="sr_1")
        assets.create(source="task_output", task_id="sr_1")

        self.assertEqual(saved["uri"], "sparkray://a/ast_hero")
        first, second = transport.calls
        self.assertEqual(first["method"], "POST")
        self.assertEqual(first["url"], f"{API}/assets")
        self.assertEqual(first["body"], {"source": "task_output", "taskId": "sr_1"})
        self.assertRegex(first["headers"]["Idempotency-Key"], UUID)
        self.assertRegex(second["headers"]["Idempotency-Key"], UUID)
        # Counter-proof: a generated key is per call, never a constant that would replay the first
        # save instead of making a second one.
        self.assertNotEqual(
            first["headers"]["Idempotency-Key"], second["headers"]["Idempotency-Key"]
        )

    def test_each_source_sends_only_its_own_fields(self):
        transport = Transport([ok(asset()), ok(asset())])
        assets = make_client(transport).assets

        assets.create(source="task_output", task_id=" sr_1 ", key="out/0.png", name="Hero")
        assets.create(source="upload", file_id="fil_1")

        self.assertEqual(
            [call["body"] for call in transport.calls],
            [
                {"source": "task_output", "taskId": "sr_1", "key": "out/0.png", "name": "Hero"},
                {"source": "upload", "fileId": "fil_1"},
            ],
        )

    def test_a_caller_key_is_sent_unchanged_and_a_blank_one_sends_nothing(self):
        transport = Transport([ok(asset())])
        assets = make_client(transport).assets

        assets.create(source="upload", file_id="fil_1", idempotency_key="save-still-1")
        self.assertEqual(transport.calls[0]["headers"]["Idempotency-Key"], "save-still-1")

        with self.assertRaisesRegex(ValueError, "idempotency_key is required"):
            assets.create(source="upload", file_id="fil_1", idempotency_key="   ")
        self.assertEqual(len(transport.calls), 1, "a blank key must fail before any request")

    def test_a_transport_retry_replays_the_same_idempotency_key(self):
        transport = Transport([
            failure(503, code=503),
            TimeoutError("socket timed out"),
            ok(asset()),
        ])
        make_client(transport, max_retries=2).assets.create(source="upload", file_id="fil_1")

        keys = [call["headers"]["Idempotency-Key"] for call in transport.calls]
        self.assertEqual(len(keys), 3)
        self.assertRegex(keys[0], UUID)
        # A retry under a new key could save the file twice.
        self.assertEqual(len(set(keys)), 1)

    def test_a_malformed_save_is_refused_before_any_request(self):
        transport = Transport([])
        assets = make_client(transport).assets
        cases = [
            ({"source": "file"}, "source must be one of"),
            # Importing by URL is not part of the asset routes.
            ({"source": "url"}, "source must be one of"),
            ({"source": "task_output"}, "task_id is required"),
            ({"source": "task_output", "task_id": "  "}, "task_id is required"),
            ({"source": "upload"}, "file_id is required"),
            ({"source": "upload", "file_id": "fil_1", "task_id": "sr_1"},
             "task_id does not apply"),
            ({"source": "task_output", "task_id": "sr_1", "file_id": "fil_1"},
             "file_id does not apply"),
            ({"source": "task_output", "task_id": "sr_1", "key": " "}, "key must not be blank"),
            ({"source": "upload", "file_id": 42}, "file_id must be a string"),
            ({"source": "upload", "file_id": "fil_1", "name": 7}, "name must be a string"),
        ]
        for arguments, message in cases:
            with self.subTest(arguments=arguments), self.assertRaisesRegex(ValueError, message):
                assets.create(**arguments)
        self.assertEqual(transport.calls, [])


class ListAssetsTests(unittest.TestCase):
    def test_list_encodes_every_filter_and_repeats_model_and_tag(self):
        transport = Transport([
            ok({"items": [asset()], "usage": {"count": 1, "bytes": 1843201},
                "limits": {"maxCount": 1, "maxBytes": 1, "maxFileBytes": 1,
                           "nameMaxChars": 120}, "nextCursor": None}),
            ok({"items": []}),
        ])
        assets = make_client(transport).assets

        listing = assets.list(
            kind="image", source="task_output", q="hero portrait",
            model=["m/a/b", "m/c/d"], tag=["hero", "draft"],
        )
        assets.list()

        self.assertEqual(listing["items"][0]["uri"], "sparkray://a/ast_hero")
        first = transport.calls[0]
        self.assertEqual(path(first), "/api/v1/assets")
        self.assertEqual(
            query(first),
            {
                "kind": ["image"],
                "source": ["task_output"],
                "q": ["hero portrait"],
                # Repeated parameters: every tag must match, so they are not comma-joined.
                "model": ["m/a/b", "m/c/d"],
                "tag": ["hero", "draft"],
            },
        )
        # No filters means no query string at all.
        self.assertEqual(transport.calls[1]["url"], f"{API}/assets")

    def test_favorite_false_is_sent_and_none_is_omitted(self):
        transport = Transport([ok({"items": []}), ok({"items": []}), ok({"items": []})])
        assets = make_client(transport).assets

        assets.list(favorite=True)
        assets.list(favorite=False)
        assets.list(favorite=None)

        self.assertEqual(query(transport.calls[0])["favorite"], ["true"])
        # Counter-proof: False is a filter of its own ("not favorites"). Dropping it as falsy would
        # quietly return favorites and non-favorites alike.
        self.assertEqual(query(transport.calls[1])["favorite"], ["false"])
        self.assertNotIn("favorite", query(transport.calls[2]))

        with self.assertRaisesRegex(ValueError, "favorite"):
            assets.list(favorite="false")
        self.assertEqual(len(transport.calls), 3)

    def test_sort_and_a_single_tag_are_sent(self):
        transport = Transport([ok({"items": [asset(favorite=True)]})])
        make_client(transport).assets.list(favorite=True, tag="hero", sort="name", q="hero")
        self.assertEqual(
            query(transport.calls[0]),
            {"q": ["hero"], "favorite": ["true"], "tag": ["hero"], "sort": ["name"]},
        )

    def test_an_invalid_sort_sends_nothing(self):
        transport = Transport([])
        assets = make_client(transport).assets

        for sort in ("newest", "Name", ""):
            with self.subTest(sort=sort), self.assertRaisesRegex(ValueError, "sort must be one of"):
                assets.list(sort=sort)
        # The iterator checks its arguments when it is created, not on the first next().
        with self.assertRaisesRegex(ValueError, "sort must be one of"):
            assets.iter_all(sort="largest")
        self.assertEqual(transport.calls, [])

    def test_empty_and_malformed_filters_send_nothing(self):
        transport = Transport([])
        assets = make_client(transport).assets
        cases = [
            ({"q": ""}, "q must not be an empty string"),
            ({"kind": ""}, "kind must not be an empty string"),
            ({"source": ""}, "source must be one of"),
            ({"source": "url"}, "source must be one of"),
            ({"tag": ""}, "tag must not be an empty string"),
            ({"tag": ["hero", ""]}, "tag must not be an empty string"),
            ({"tag": []}, "tag must not be empty"),
            ({"model": ""}, "model must not be an empty string"),
        ]
        for arguments, message in cases:
            with self.subTest(arguments=arguments), self.assertRaisesRegex(ValueError, message):
                assets.list(**arguments)
        self.assertEqual(transport.calls, [])

    def test_a_400_is_raised_as_is_and_not_retried(self):
        transport = Transport([failure(400, code=400, msg="unknown filter")])
        sleeps: list[float] = []
        with self.assertRaises(client_module.SparkRayApiError) as raised:
            make_client(transport, max_retries=3, sleeps=sleeps).assets.list(sort="oldest")
        self.assertEqual(raised.exception.status, 400)
        self.assertEqual(raised.exception.code, 400)
        self.assertEqual(raised.exception.request_id, "req_fail")
        self.assertEqual(str(raised.exception), "unknown filter")
        # The identical request gets the identical answer, so resending only burns the rate limit.
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])


class IterateAssetsTests(unittest.TestCase):
    def test_iter_all_reads_the_whole_library_in_one_request(self):
        transport = Transport([
            ok({"items": [asset("ast_1"), asset("ast_2")], "nextCursor": None}),
        ])
        ids = [
            item["id"]
            for item in make_client(transport).assets.iter_all(
                kind="video", sort="name", favorite=False
            )
        ]
        self.assertEqual(ids, ["ast_1", "ast_2"])
        # The library is not paginated: one request, with the filters.
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(
            query(transport.calls[0]),
            {"kind": ["video"], "favorite": ["false"], "sort": ["name"]},
        )

    def test_iter_all_is_lazy(self):
        transport = Transport([ok({"items": [asset("ast_1"), asset("ast_2")]})])
        iterator = make_client(transport).assets.iter_all()
        self.assertEqual(transport.calls, [], "nothing is fetched until iteration starts")
        self.assertEqual(next(iterator)["id"], "ast_1")
        self.assertEqual(len(transport.calls), 1)


class AssetItemTests(unittest.TestCase):
    def test_get_update_and_delete_address_one_asset_by_id_or_reference(self):
        transport = Transport([
            ok(asset()),
            ok(asset(name="Hero v2")),
            ok({"id": "ast_hero", "deleted": True}),
        ])
        assets = make_client(transport).assets

        assets.get("ast_hero")
        renamed = assets.update("sparkray://a/ast_hero", name="Hero v2")
        deleted = assets.delete("  ast_hero  ")

        self.assertEqual(renamed["name"], "Hero v2")
        self.assertEqual(deleted, {"id": "ast_hero", "deleted": True})
        self.assertEqual(
            [(call["method"], call["url"]) for call in transport.calls],
            [
                ("GET", f"{API}/assets/ast_hero"),
                ("PATCH", f"{API}/assets/ast_hero"),
                ("DELETE", f"{API}/assets/ast_hero"),
            ],
        )
        self.assertEqual(transport.calls[1]["body"], {"name": "Hero v2"})
        # Rename and delete are safe to repeat, so they carry no Idempotency-Key.
        self.assertNotIn("Idempotency-Key", transport.calls[1]["headers"])
        self.assertNotIn("Idempotency-Key", transport.calls[2]["headers"])
        self.assertIsNone(transport.calls[2]["body"])

    def test_update_sends_only_the_fields_given(self):
        transport = Transport([
            ok(asset(favorite=True)),
            ok(asset(favorite=False, name="Hero v3")),
            ok(asset(tags=["hero"])),
            ok(asset(tags=[])),
        ])
        assets = make_client(transport).assets

        starred = assets.update("sparkray://a/ast_hero", favorite=True)
        assets.update("ast_hero", name="Hero v3", favorite=False)
        assets.update("ast_hero", tags=["hero"])
        assets.update("ast_hero", tags=[])

        self.assertTrue(starred["favorite"])
        # A favorite toggle must leave the name alone, so no name key is sent at all.
        self.assertEqual(transport.calls[0]["body"], {"favorite": True})
        # Counter-proof: False is a value to send, not an absent field.
        self.assertEqual(transport.calls[1]["body"], {"name": "Hero v3", "favorite": False})
        self.assertEqual(transport.calls[2]["body"], {"tags": ["hero"]})
        # An empty list clears the tags; it is sent, not dropped.
        self.assertEqual(transport.calls[3]["body"], {"tags": []})

    def test_an_update_with_nothing_to_change_sends_nothing(self):
        transport = Transport([])
        assets = make_client(transport).assets
        with self.assertRaisesRegex(ValueError, "needs a name, a favorite flag, tags"):
            assets.update("ast_hero")
        with self.assertRaisesRegex(ValueError, "favorite must be True or False"):
            assets.update("ast_hero", favorite=1)
        with self.assertRaisesRegex(ValueError, "tags must be a list of strings"):
            assets.update("ast_hero", tags="hero")
        with self.assertRaisesRegex(ValueError, "tags must be a list of strings"):
            assets.update("ast_hero", tags=["hero", 1])
        self.assertEqual(transport.calls, [])

    def test_ids_are_path_encoded_and_empty_references_send_nothing(self):
        transport = Transport([ok(asset())])
        assets = make_client(transport).assets

        assets.get("ast_a/../b")
        self.assertEqual(transport.calls[0]["url"], f"{API}/assets/ast_a%2F..%2Fb")

        for bad in ("", "   ", "sparkray://a/", "sparkray://a/   ", "ast_a\nHost: evil", None):
            with self.subTest(asset_id=bad), self.assertRaises(ValueError):
                assets.get(bad)
            with self.subTest(asset_id=bad), self.assertRaises(ValueError):
                assets.delete(bad)
            with self.subTest(asset_id=bad), self.assertRaises(ValueError):
                assets.update(bad, name="x")
        self.assertEqual(len(transport.calls), 1)

    def test_an_unknown_asset_404_is_raised_as_is_and_not_retried(self):
        transport = Transport([failure(404, code=404, msg="asset not found")])
        with self.assertRaises(client_module.SparkRayApiError) as raised:
            make_client(transport, max_retries=2).assets.get("ast_gone")
        self.assertEqual(raised.exception.status, 404)
        self.assertEqual(raised.exception.code, 404)
        self.assertIsNone(raised.exception.reason)
        self.assertEqual(len(transport.calls), 1)

class ReasonTests(unittest.TestCase):
    def test_the_exported_constants_match_the_pinned_contract(self):
        # The same comparison scripts/check_contract.py makes against the published contract, run
        # here against the pinned copy so it needs no network.
        reasons = contract_enum("    ErrorEnvelope:", "                reason:")
        self.assertEqual(set(client_module.ERROR_REASONS), reasons)
        self.assertLessEqual(set(client_module.ASSET_ERROR_REASONS), reasons)
        self.assertEqual(
            set(client_module.ASSET_SORTS),
            contract_enum("operationId: listAssets", "name: sort"),
        )
        self.assertEqual(
            set(client_module.ASSET_SOURCES),
            contract_enum("    AssetCreateRequest:", "source:"),
        )
        self.assertEqual(client_module.ASSET_ERROR_REASONS,
                         frozenset({"ASSET_UNAVAILABLE", "LIBRARY_FULL"}))

    def test_data_reason_becomes_the_error_reason_unknown_values_included(self):
        transport = Transport([
            failure(409, code=409, data={"reason": "LIBRARY_FULL"}),
            failure(400, code=400, data={"reason": "REASON_FROM_THE_FUTURE"}),
            failure(400, code=400),
            failure(400, code=400, data={"reason": 42}),
            failure(400, code=400, data={"reason": ""}),
        ])
        assets = make_client(transport).assets
        reasons = []
        for _ in range(5):
            with self.assertRaises(client_module.SparkRayApiError) as raised:
                assets.create(source="upload", file_id="fil_1")
            self.assertIn(raised.exception.status, (400, 409))
            self.assertEqual(raised.exception.request_id, "req_fail")
            reasons.append(raised.exception.reason)

        self.assertEqual(
            reasons, ["LIBRARY_FULL", "REASON_FROM_THE_FUTURE", None, None, None]
        )
        self.assertTrue(client_module.is_asset_error_reason("LIBRARY_FULL"))
        self.assertTrue(client_module.is_asset_error_reason("ASSET_UNAVAILABLE"))
        self.assertFalse(client_module.is_asset_error_reason("REASON_FROM_THE_FUTURE"))
        self.assertFalse(client_module.is_asset_error_reason(None))

    def test_a_forbidden_library_names_the_missing_permission_and_is_never_retried(self):
        transport = Transport([failure(403, code=403)])
        with self.assertRaises(client_module.SparkRayMissingCapabilityError) as raised:
            make_client(transport, max_retries=2).assets.list()
        self.assertEqual(raised.exception.status, 403)
        self.assertEqual(raised.exception.capability, "read_assets")
        self.assertIn("read_assets permission", str(raised.exception))
        self.assertNotIn("balance", raised.exception.recovery)
        self.assertEqual(len(transport.calls), 1, "a 403 is a decision, not a transient failure")

    def test_the_daily_limit_is_handed_back_with_its_reason_instead_of_waited_out(self):
        transport = Transport([
            failure(429, {"Retry-After": "3600"}, code=429),
            ok(asset()),
        ])
        sleeps: list[float] = []
        with self.assertRaises(client_module.SparkRayApiError) as raised:
            make_client(transport, max_retries=3, sleeps=sleeps).assets.create(
                source="upload", file_id="fil_1"
            )
        self.assertIsInstance(raised.exception, client_module.SparkRayRateLimitError)
        self.assertEqual(raised.exception.retry_after_seconds, 3600.0)
        self.assertEqual(raised.exception.request_id, "req_fail")
        # Waiting until midnight UTC does not fit in a 30-second request budget. Sleeping out the
        # budget would end in a local timeout that hides all three fields above.
        self.assertEqual(len(transport.calls), 1)
        self.assertEqual(sleeps, [])

    def test_a_short_retry_after_is_still_honoured(self):
        # Counter-proof for the test above: only a wait longer than the remaining budget skips the
        # retry. A rate limit that clears in a second is retried as before.
        transport = Transport([
            failure(429, {"Retry-After": "1"}, code=429),
            ok({"items": []}),
        ])
        sleeps: list[float] = []
        page = make_client(transport, max_retries=3, sleeps=sleeps).assets.list()
        self.assertEqual(page, {"items": []})
        self.assertEqual(len(transport.calls), 2)
        # Positive jitter (+0..20%) on Retry-After: with random_value=0.5, 1.0 -> 1.1.
        self.assertEqual(len(sleeps), 1)
        self.assertGreaterEqual(sleeps[0], 1.0)
        self.assertLessEqual(sleeps[0], 1.2)


UPLOAD_TICKET = {
    "fileId": "fil_9",
    "key": "tmp/fil_9",
    "uploadUrl": "https://storage.example/upload/fil_9?X-Amz-Signature=deadbeef",
    "method": "PUT",
    "headers": {"Content-Type": "image/png", "Content-Length": "4"},
    "expiresAt": "2026-10-12T00:10:00Z",
    "maxBytes": 10485760,
}
COMMITTED = {
    "fileId": "fil_9",
    "status": "ready",
    "bytes": 4,
    "contentType": "image/png",
    "sha256": "a" * 64,
    "uri": "sparkray://f/fil_9",
    "expiresAt": "2026-10-13T00:00:00Z",
}


class UploadAndSaveTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

    def write(self, name: str, data: bytes = b"\x89PNG") -> str:
        file_path = os.path.join(self.directory.name, name)
        with open(file_path, "wb") as handle:
            handle.write(data)
        return file_path

    def test_upload_file_uploads_commits_and_saves_under_the_file_name(self):
        file_path = self.write("hero portrait.png")
        transport = Transport([
            ok(UPLOAD_TICKET),
            (200, {}, b""),
            ok(COMMITTED),
            ok(asset("ast_up", source="upload", name="hero portrait.png")),
        ])
        saved = make_client(transport).assets.upload_file(file_path)

        self.assertEqual(saved["id"], "ast_up")
        self.assertEqual(
            [call["method"] for call in transport.calls], ["POST", "PUT", "POST", "POST"]
        )
        self.assertNotIn("Authorization", transport.calls[1]["headers"])
        save = transport.calls[3]
        self.assertEqual(save["url"], f"{API}/assets")
        self.assertEqual(
            save["body"], {"source": "upload", "fileId": "fil_9", "name": "hero portrait.png"}
        )
        self.assertRegex(save["headers"]["Idempotency-Key"], UUID)

    def test_an_explicit_name_wins_and_a_failed_upload_saves_nothing(self):
        file_path = self.write("clip.mp4", b"\x00\x00\x00\x18")
        ticket = {**UPLOAD_TICKET, "headers": {}, "maxBytes": 94371840}
        named = Transport([
            ok(ticket),
            (200, {}, b""),
            ok({**COMMITTED, "contentType": "video/mp4"}),
            ok(asset("ast_clip", kind="video", source="upload", name="Opening shot")),
        ])
        make_client(named).assets.upload_file(file_path, name="Opening shot")
        self.assertEqual(
            named.calls[3]["body"], {"source": "upload", "fileId": "fil_9", "name": "Opening shot"}
        )

        failing = Transport([ok(ticket), (403, {}, b"<Error>denied</Error>")])
        with self.assertRaises(client_module.SparkRayUploadError):
            make_client(failing).assets.upload_file(file_path)
        self.assertEqual(len(failing.calls), 2, "nothing is saved when the bytes never arrived")

    def test_the_default_name_is_cut_to_80_characters_not_bytes(self):
        # Two-byte Cyrillic and Greek plus four-byte emoji: 85 characters, 172 bytes of UTF-8,
        # which stays inside the 255-byte file name limit of common file systems.
        emoji = "\N{GRINNING FACE}"
        long_name = ("\u0436\u03bb" * 39) + emoji * 3 + ".png"
        file_path = self.write(long_name)
        transport = Transport([ok(UPLOAD_TICKET), (200, {}, b""), ok(COMMITTED), ok(asset())])
        make_client(transport).assets.upload_file(file_path)

        sent = transport.calls[3]["body"]["name"]
        # Cut on characters, so the cut lands between two whole emoji rather than inside one.
        self.assertEqual(sent, ("\u0436\u03bb" * 39) + emoji * 2)
        self.assertEqual(len(sent), 80)

    def test_lora_weights_upload_as_octet_stream(self):
        lora = "application/octet-stream"
        self.assertEqual(client_module.content_type_for_path("/tmp/style.safetensors"), lora)
        self.assertEqual(client_module.content_type_for_path("STYLE.SAFETENSORS"), lora)
        transport = Transport([ok({**UPLOAD_TICKET, "maxBytes": 104857600})])
        make_client(transport).create_upload_url(content_type=lora, byte_count=104857600)
        self.assertEqual(transport.calls[0]["body"], {"contentType": lora, "bytes": 104857600})


class NamespaceTests(unittest.TestCase):
    def test_each_client_gets_its_own_namespace_bound_to_it(self):
        first = make_client(Transport([ok({"items": []})]))
        second = make_client(Transport([]))
        self.assertIsInstance(first.assets, client_module.SparkRayAssets)
        self.assertIsNot(first.assets, second.assets)
        first.assets.list()
        # The namespace sends through its own client's transport and credentials.
        self.assertEqual(
            first.transport.calls[0]["headers"]["Authorization"], "Bearer sk-sr-test_0000"
        )
        self.assertEqual(second.transport.calls, [])


if __name__ == "__main__":
    unittest.main()
