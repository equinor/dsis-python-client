"""
Unit tests for DSISClient.execute_query with max_pages parameter.

Tests verify that execute_query correctly handles:
- max_pages=-1: yield all pages (default, unlimited)
- max_pages=N: yield up to N pages, stopping early if fewer pages available
"""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from dsis_client.api import DSISAPIError


def make_config():
    """Create a minimal config-like object for DSISClient initialization.

    We don't need a full DSISConfig here; just provide the attributes used by
    the client for building endpoints and initializing auth/session.
    """
    return SimpleNamespace(
        environment=SimpleNamespace(value="dev"),
        tenant_id="t",
        client_id="c",
        client_secret="s",
        access_app_id="a",
        dsis_username="u",
        dsis_password="p",
        subscription_key_dsauth="k1",
        subscription_key_dsdata="k2",
        dsis_site="qa",
        data_endpoint="https://example.org",
    )


def _make_client_and_patch(monkeypatch, district, project, response):
    """Helper to create a DSISClient and monkeypatch its _request to return response.

    If response is a list of pages, the _request will return them in order for
    subsequent calls (to simulate OData paging). If response is a single dict,
    it will always be returned.
    Returns (client, qb, collector) where collector is a small object used by tests
    to assert call counts or inspect endpoints.
    """
    from dsis_client.api.auth import DSISAuth
    from dsis_client.api.client import DSISClient
    from dsis_client.api.query import QueryBuilder  # type: ignore[import-untyped]

    # Stub out token acquisition so the eager get_auth_headers() in __init__
    # doesn't attempt real HTTP calls.
    monkeypatch.setattr(
        DSISAuth, "get_auth_headers", lambda self: {"Authorization": "Bearer fake"}
    )

    cfg = make_config()
    client = DSISClient(cfg)

    qb = QueryBuilder(
        model_name="Model",
        district_id=district,
        project=project,
        model_version="1",
    )
    qb.schema("MySchema")

    # Normalize response into pages list
    pages = response if isinstance(response, list) else [response]
    state = {"idx": 0}

    def fake_request(endpoint, params=None, timeout=None):
        i = state["idx"]
        if i < len(pages):
            page = pages[i]
        else:
            page = pages[-1]
        state["idx"] += 1
        return page

    monkeypatch.setattr(client, "_request", fake_request)
    return client, qb, state


def test_execute_query_max_pages_unlimited(monkeypatch):
    """Test that max_pages=-1 (default) yields all items across multiple pages."""
    # Arrange: multi-page response with nextLinks
    pages = [
        {"value": [{"id": 1}, {"id": 2}], "odata.nextLink": "MySchema?page=2"},
        {"value": [{"id": 3}]},
    ]

    client, qb, _state = _make_client_and_patch(monkeypatch, "D", "F", pages)

    # Act: fetch all pages (default max_pages=-1)
    results = list(client.execute_query(qb, cast=False, max_pages=-1))

    # Assert: all items from all pages are yielded
    assert results == [{"id": 1}, {"id": 2}, {"id": 3}]


def test_execute_query_max_pages_limited(monkeypatch):
    """Test that max_pages=1 returns only items from the first page."""
    # Arrange: single page response
    sample = {"value": [{"x": 9}], "odata.nextLink": None}
    client, qb, _state = _make_client_and_patch(monkeypatch, "D2", "F2", sample)

    # Act: fetch only 1 page
    result = list(client.execute_query(qb, cast=False, max_pages=1))

    # Assert: result contains only items from the first page
    assert result == sample["value"]


@pytest.fixture
def count_client(monkeypatch):
    client, query, _ = _make_client_and_patch(monkeypatch, "D", "P", {})
    get = Mock(return_value=SimpleNamespace(status_code=200, content=b"87"))
    monkeypatch.setattr(client._session, "get", get)
    return client, query, get


@pytest.mark.parametrize("body", [b"87", b" \n87\r\n", b"0"])
def test_count_uses_plain_text_endpoint_without_query_params(count_client, body):
    client, query, get = count_client
    get.return_value.content = body
    query.select("name").expand("children").filter("depth gt 100")
    query.format("xml")

    assert client.count(query, timeout=(5, 30)) == int(body)
    get.assert_called_once_with(
        "https://example.org/Model/1/D/P/MySchema/$count",
        headers={"Authorization": "Bearer fake", "Accept": "text/plain"},
        params=None,
        stream=False,
        timeout=(5, 30),
    )


def test_count_missing_endpoint_raises(count_client):
    client, query, get = count_client
    get.return_value.status_code = 404

    with pytest.raises(DSISAPIError, match="Count endpoint not found"):
        client.count(query)


@pytest.mark.parametrize("body", [b"not an integer", b"87.5", b""])
def test_count_non_integer_raises(count_client, body):
    client, query, get = count_client
    get.return_value.content = body

    with pytest.raises(DSISAPIError) as exc_info:
        client.count(query)
    assert str(exc_info.value) == f"Invalid count response: {body.decode()}"


@pytest.mark.parametrize("native_uid", ["123", ""])
def test_count_entity_query_raises(count_client, native_uid):
    client, query, get = count_client
    query.entity(native_uid)

    with pytest.raises(ValueError, match="single entity"):
        client.count(query)
    get.assert_not_called()


def test_count_requires_query_builder(count_client):
    client, _, get = count_client

    with pytest.raises(TypeError, match="Expected QueryBuilder"):
        client.count("MySchema")
    get.assert_not_called()


def test_count_requires_schema(count_client):
    client, query, get = count_client
    query.reset()

    with pytest.raises(ValueError, match="schema must be set"):
        client.count(query)
    get.assert_not_called()
