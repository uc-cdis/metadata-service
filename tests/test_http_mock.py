import httpx2
import pytest

from http_mock import httpx2_mock, NotMockedError


def test_return_value_and_call_tracking():
    """A mocked route returns its response and records calls."""
    route = httpx2_mock.get("http://test/ok").mock(
        return_value=httpx2.Response(200, json={"a": 1})
    )
    assert not route.called
    res = httpx2.get("http://test/ok")
    assert res.json() == {"a": 1}
    assert route.called


def test_unmocked_request_fails():
    """Requests matching no route raise `NotMockedError`."""
    httpx2_mock.get("http://test/ok").mock(return_value=httpx2.Response(200))
    with pytest.raises(NotMockedError):
        httpx2.get("http://test/other")


def test_query_params_matching():
    """Route query params must be present in the request; others are ignored."""
    httpx2_mock.get("http://test/ok?a=1").mock(return_value=httpx2.Response(200))
    assert httpx2.get("http://test/ok?a=1&b=2").status_code == 200
    with pytest.raises(NotMockedError):
        httpx2.get("http://test/ok?a=2")
    with pytest.raises(NotMockedError):
        httpx2.get("http://test/ok")


@pytest.mark.parametrize("side_effect", [httpx2.TimeoutException, Exception])
def test_exception_side_effects(side_effect):
    """Exception classes and instances given as side effect are raised."""
    httpx2_mock.get("http://test/ok").mock(side_effect=side_effect)
    with pytest.raises(side_effect):
        httpx2.get("http://test/ok")
    httpx2_mock.get("http://test/ok").mock(side_effect=side_effect("exc instance"))
    with pytest.raises(side_effect, match="exc instance"):
        httpx2.get("http://test/ok")


def test_callable_side_effect():
    """A callable side effect receives the request"""
    route = httpx2_mock.post("http://test/ok").mock(
        side_effect=lambda request: httpx2.Response(200, content=request.content)
    )
    assert httpx2.post("http://test/ok", content=b"hi").content == b"hi"
    assert httpx2_mock.post("http://test/ok") is route
    route.mock(return_value=httpx2.Response(500))
    assert httpx2.post("http://test/ok").status_code == 500
    assert len(route.calls) == 2


def test_override_route():
    """Re-registering a route overrides it."""
    route = httpx2_mock.post("http://test/ok").mock(return_value=httpx2.Response(200))
    assert httpx2.post("http://test/ok").status_code == 200

    # `httpx2_mock._request` should return the existing route
    assert httpx2_mock.post("http://test/ok") is route

    route.mock(return_value=httpx2.Response(500))
    assert httpx2.post("http://test/ok").status_code == 500
    assert len(route.calls) == 2


async def test_async_client_is_mocked():
    """The async client is routed to the mock router."""
    httpx2_mock.delete("http://test/ok").mock(return_value=httpx2.Response(204))
    async with httpx2.AsyncClient() as client:
        assert (await client.delete("http://test/ok")).status_code == 204


def test_clear_removes_routes():
    """`clear` removes all routes."""
    httpx2_mock.get("http://test/ok").mock(return_value=httpx2.Response(200))
    httpx2_mock.clear()
    with pytest.raises(NotMockedError):
        httpx2.get("http://test/ok")


def test_json_body_matching():
    """Routes with a JSON body only match requests with that body."""
    httpx2_mock.post("http://test/ok", json={"q": 1}).mock(
        return_value=httpx2.Response(200)
    )
    httpx2_mock.post("http://test/ok", json={"q": 2}).mock(
        return_value=httpx2.Response(201)
    )
    assert httpx2.post("http://test/ok", json={"q": 1}).status_code == 200
    assert httpx2.post("http://test/ok", json={"q": 2}).status_code == 201
    with pytest.raises(NotMockedError):
        httpx2.post("http://test/ok", json={"q": 3})
