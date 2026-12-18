"""``PaginatedAPIDataset`` loads every page of a paginated HTTP(S) API.
It uses the python requests library: https://requests.readthedocs.io/en/latest/
"""

from __future__ import annotations

from collections.abc import Iterator
from copy import deepcopy
from typing import Any, NoReturn
from urllib.parse import urljoin, urlsplit

import requests
from kedro.io.core import AbstractDataset, DatasetError
from requests.auth import AuthBase

_DEFAULT_PORTS = {"http": 80, "https": 443}


def _origin(url: str) -> tuple[str, str | None, int | None]:
    """Return the scheme, host and port of a URL, filling in the default port."""
    parts = urlsplit(url)
    return parts.scheme, parts.hostname, parts.port or _DEFAULT_PORTS.get(parts.scheme)


class PaginatedAPIDataset(AbstractDataset[NoReturn, Iterator[requests.Response]]):
    """``PaginatedAPIDataset`` loads every page of a paginated HTTP(S) API.
    It uses the python requests library: https://requests.readthedocs.io/en/latest/

    ``load()`` returns a lazy iterator of ``requests.Response`` objects, one per
    page. A page is only requested when the iterator reaches it, so a node can
    stop early without fetching the remaining pages. Extracting the records from
    each response is left to the node.

    The link to the next page is read from the JSON body at ``next_url_path``, or,
    when ``next_url_path`` is not set, from the ``Link`` response header. Relative
    links are resolved against the URL of the page they were found on. Pagination
    stops when a page has no next link.

    Next links are only followed to the same scheme, host and port as ``url``, so
    credentials are never sent to another server. Loading also fails if a next
    link points to a page that was already requested.

    HTTP errors, including ``429 Too Many Requests``, raise a ``DatasetError``.
    Retries and rate limiting are not handled by the dataset.

    This is a read-only dataset: saving is not supported.

    Examples:
        Using the [YAML API](https://docs.kedro.org/en/stable/catalog-data/data_catalog_yaml_examples/):

        ```yaml
        articles:
          type: kedro_datasets_experimental.api.PaginatedAPIDataset
          url: https://api.spaceflightnewsapi.net/v4/articles
          next_url_path: next
          max_pages: 5
          load_args:
            params:
              news_site: NASA
            timeout: 30
        ```

        Using the [Python API](https://docs.kedro.org/en/stable/catalog-data/advanced_data_catalog_usage/):

        >>> from kedro_datasets_experimental.api import PaginatedAPIDataset
        >>>
        >>> dataset = PaginatedAPIDataset(
        ...     url="https://api.spaceflightnewsapi.net/v4/articles",
        ...     next_url_path="next",
        ...     max_pages=5,
        ...     load_args={"params": {"news_site": "NASA"}, "timeout": 30},
        ... )
        >>> pages = dataset.load()  # doctest: +SKIP
        >>> articles = [
        ...     article for page in pages for article in page.json()["results"]
        ... ]  # doctest: +SKIP
    """

    def __init__(  # noqa: PLR0913
        self,
        *,
        url: str,
        next_url_path: str | None = None,
        max_pages: int | None = None,
        load_args: dict[str, Any] | None = None,
        credentials: tuple[str, str] | list[str] | AuthBase | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        """Creates a new instance of ``PaginatedAPIDataset``.

        Args:
            url: The URL of the first page.
            next_url_path: Dot-separated path to the next page link in the JSON
                body of each page, such as ``next`` or ``links.next``. If ``None``
                (the default), the ``Link`` response header is used instead.
            max_pages: Maximum number of pages to request. Loading stops after this
                many pages. If ``None`` (the default), all pages are requested.
            load_args: Additional arguments passed to ``requests.Session.request``
                for every page, such as ``headers`` or ``timeout``:
                https://requests.readthedocs.io/en/latest/api.html#requests.request
                ``params`` are only sent with the first request, because next
                links already carry their query string.
            credentials: Allows specifying secrets in credentials.yml.
                Expected format is ``('login', 'password')`` if given as a tuple or
                list. An ``AuthBase`` instance can be provided for more complex cases.
            metadata: Any arbitrary metadata.
                This is ignored by Kedro, but may be consumed by users or external plugins.

        Raises:
            ValueError: If both ``credentials`` and ``load_args["auth"]`` are given.
        """
        super().__init__()

        self._load_args = deepcopy(load_args or {})
        auth = self._load_args.pop("auth", None)
        if credentials is not None and auth is not None:
            raise ValueError("Cannot specify both auth and credentials.")
        self._auth = credentials or auth
        if isinstance(self._auth, list):
            self._auth = tuple(self._auth)

        self._url = url
        self._next_url_path = next_url_path
        self._max_pages = max_pages
        self.metadata = metadata

    def _describe(self) -> dict[str, Any]:
        return {
            "url": self._url,
            "next_url_path": self._next_url_path,
            "max_pages": self._max_pages,
            "load_args": self._load_args,
        }

    def load(self) -> Iterator[requests.Response]:
        """Returns a lazy iterator over the pages of the API.

        Returns:
            An iterator of ``requests.Response`` objects, one per page.
        """
        return self._iter_pages()

    def save(self, data: NoReturn) -> None:
        """Saving to ``PaginatedAPIDataset`` is not supported.

        Args:
            data: Data to save.

        Raises:
            DatasetError: Always raised as saving is not supported.
        """
        raise DatasetError("Saving to PaginatedAPIDataset is not supported.")

    def _iter_pages(self) -> Iterator[requests.Response]:
        request_args = {**self._load_args, "auth": self._auth}
        origin = _origin(self._url)
        requested: set[str] = set()
        url: str | None = self._url

        with requests.Session() as session:
            while url is not None:
                if self._max_pages is not None and len(requested) >= self._max_pages:
                    return
                if url in requested:
                    raise DatasetError(
                        f"Pagination loop detected: '{url}' was already requested."
                    )
                requested.add(url)

                response = self._request(session, url, request_args)
                yield response

                # The next link already carries the query string.
                request_args.pop("params", None)
                url = self._next_url(response)
                if url is not None and _origin(url) != origin:
                    raise DatasetError(
                        f"Refusing to follow next page link '{url}' to a different "
                        f"host than '{self._url}'."
                    )

    @staticmethod
    def _request(
        session: requests.Session, url: str, request_args: dict[str, Any]
    ) -> requests.Response:
        try:
            response = session.request("GET", url, **request_args)
            response.raise_for_status()
        except requests.exceptions.HTTPError as exc:
            raise DatasetError(f"Failed to fetch page '{url}'", exc) from exc
        except OSError as exc:
            raise DatasetError("Failed to connect to the remote server") from exc
        return response

    def _next_url(self, response: requests.Response) -> str | None:
        if self._next_url_path is None:
            next_link = response.links.get("next", {}).get("url")
        else:
            try:
                next_link = response.json()
            except ValueError as exc:
                raise DatasetError(
                    f"Page '{response.url}' is not JSON, so 'next_url_path' "
                    f"cannot be read from it."
                ) from exc
            for key in self._next_url_path.split("."):
                next_link = next_link.get(key) if isinstance(next_link, dict) else None

        if not next_link:
            return None
        return urljoin(response.url, next_link)
