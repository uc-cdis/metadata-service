"""
Minimal router for mocking `httpx2` requests in tests. The `mock_httpx2_calls` fixture
in `conftest.py` routes all `httpx2` requests to `httpx2_mock` and resets its
routes between tests.

`side_effect` can be a function taking the request and returning a response, or an
exception (class or instance) to raise.

Example usage:
    route1 = httpx2_mock.get("http://test/path1").mock(
        side_effect=Exception
    )

    route2 = httpx2_mock.get("http://test/path2").mock(
        return_value=httpx2.Response(200, json={})
    )
    [...]
    assert route2.called
"""

import json as jsonlib
from dataclasses import dataclass, field
from functools import partialmethod
from typing import Any

import httpx2


class NotMockedError(AssertionError):
    """A request matched no mocked route."""


@dataclass
class Route:
    """A mocked endpoint"""

    method: str
    url: httpx2.URL
    json: Any = None
    return_value: httpx2.Response = None
    side_effect: Any = None
    calls: list = field(default_factory=list)

    def mock(self, return_value=None, side_effect=None):
        """Set the response"""
        self.return_value, self.side_effect = return_value, side_effect
        return self

    @property
    def called(self):
        """Whether the route has been requested at least once."""
        return bool(self.calls)

    def matches(self, request):
        """
        Whether the provided `request` matches this route.
        Note that query params in the request are ignored.
        """
        url, params = request.url, request.url.params.multi_items()
        return (
            request.method == self.method
            and url.scheme == self.url.scheme
            and url.netloc == self.url.netloc
            and url.path == self.url.path
            and all(param in params for param in self.url.params.multi_items())
            and (self.json is None or jsonlib.loads(request.content) == self.json)
        )

    def respond(self, request):
        """Record the call, then return the response or raise the side effect."""
        self.calls.append(request)
        effect = self.side_effect
        if isinstance(effect, type) and issubclass(effect, BaseException):
            # This is an exception class: instantiate it.
            # Some exceptions (eg httpx2.RequestError) require a message.
            effect = effect(effect.__name__)
        if isinstance(effect, BaseException):
            raise effect
        return effect(request) if effect else self.return_value


class HTTPMock:
    """Router holding the mocked routes."""

    def __init__(self):
        self.routes = []

    def _request(self, method, url, json=None):
        """
        Get or create the route for the method, URL and optional JSON body.
        Calling this again with the same arguments returns the existing route, so a
        test can override a route registered earlier (eg by a fixture) by calling
        `.mock()` on it.
        """
        route = Route(method.upper(), httpx2.URL(url), json)
        for existing in self.routes:
            if (existing.method, existing.url, existing.json) == (
                route.method,
                route.url,
                route.json,
            ):
                return existing
        self.routes.append(route)
        return route

    get = partialmethod(_request, "GET")
    post = partialmethod(_request, "POST")
    delete = partialmethod(_request, "DELETE")

    def clear(self):
        """Remove all routes."""
        self.routes = []

    def handler(self, request):
        """
        Return the response of the first route matching `request`; raise a
        `NotMockedError` if there is none.
        """
        for route in self.routes:
            if route.matches(request):
                return route.respond(request)
        raise NotMockedError(f"Not mocked: {request.method} {request.url}")


httpx2_mock = HTTPMock()
