import base64

import pytest
import requests
from kedro.io.core import DatasetError
from requests.auth import HTTPBasicAuth

from kedro_datasets_experimental.api import PaginatedAPIDataset

BASE_URL = "http://example.com/api/items"
PAGE_2_URL = BASE_URL + "?page=2"
PAGE_3_URL = BASE_URL + "?page=3"


def _json_pages(requests_mock):
    """Register three pages that link to each other through a `next` field."""
    requests_mock.get(BASE_URL, json={"results": [1, 2], "next": PAGE_2_URL})
    requests_mock.get(PAGE_2_URL, json={"results": [3, 4], "next": PAGE_3_URL})
    requests_mock.get(PAGE_3_URL, json={"results": [5], "next": None})


class TestPaginatedAPIDataset:
    def test_load_follows_next_url_path(self, requests_mock):
        _json_pages(requests_mock)
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        pages = list(dataset.load())

        assert [page.url for page in pages] == [BASE_URL, PAGE_2_URL, PAGE_3_URL]
        assert [item for page in pages for item in page.json()["results"]] == [
            1,
            2,
            3,
            4,
            5,
        ]

    def test_load_is_lazy(self, requests_mock):
        _json_pages(requests_mock)
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        pages = dataset.load()
        assert requests_mock.call_count == 0

        next(pages)
        assert requests_mock.call_count == 1

    def test_load_follows_nested_next_url_path(self, requests_mock):
        requests_mock.get(BASE_URL, json={"links": {"next": PAGE_2_URL}})
        requests_mock.get(PAGE_2_URL, json={"links": {}})
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="links.next")

        assert [page.url for page in dataset.load()] == [BASE_URL, PAGE_2_URL]

    def test_load_stops_when_next_url_path_points_to_a_non_dict(self, requests_mock):
        requests_mock.get(BASE_URL, json={"links": ["not", "a", "dict"]})
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="links.next")

        assert len(list(dataset.load())) == 1

    def test_load_follows_link_header(self, requests_mock):
        requests_mock.get(
            BASE_URL, json=[1, 2], headers={"Link": f'<{PAGE_2_URL}>; rel="next"'}
        )
        requests_mock.get(PAGE_2_URL, json=[3])
        dataset = PaginatedAPIDataset(url=BASE_URL)

        assert [page.json() for page in dataset.load()] == [[1, 2], [3]]

    def test_load_resolves_relative_next_links(self, requests_mock):
        requests_mock.get(BASE_URL, json={"next": "?page=2"})
        requests_mock.get(PAGE_2_URL, json={"next": "/api/items?page=3"})
        requests_mock.get(PAGE_3_URL, json={})
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        assert [page.url for page in dataset.load()] == [
            BASE_URL,
            PAGE_2_URL,
            PAGE_3_URL,
        ]

    def test_load_stops_at_max_pages(self, requests_mock):
        _json_pages(requests_mock)
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next", max_pages=2)

        assert len(list(dataset.load())) == 2
        assert requests_mock.call_count == 2

    def test_params_are_only_sent_with_the_first_request(self, requests_mock):
        requests_mock.get(BASE_URL, json={"next": BASE_URL + "?page_token=abc"})
        dataset = PaginatedAPIDataset(
            url=BASE_URL,
            next_url_path="next",
            load_args={"params": {"limit": "2"}, "headers": {"X-Key": "value"}},
        )
        requests_mock.get(BASE_URL + "?page_token=abc", json={})

        list(dataset.load())

        first, second = requests_mock.request_history
        assert first.qs == {"limit": ["2"]}
        assert second.qs == {"page_token": ["abc"]}
        assert second.headers["X-Key"] == "value"

    @pytest.mark.parametrize(
        "auth_kwargs",
        [
            {"credentials": ["user", "pass"]},
            {"load_args": {"auth": ("user", "pass")}},
            {"credentials": HTTPBasicAuth("user", "pass")},
        ],
    )
    def test_auth_is_sent_with_every_request(self, requests_mock, auth_kwargs):
        _json_pages(requests_mock)
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next", **auth_kwargs)

        list(dataset.load())

        expected = "Basic " + base64.b64encode(b"user:pass").decode()
        assert all(
            request.headers["Authorization"] == expected
            for request in requests_mock.request_history
        )

    def test_credentials_and_auth_together_raise(self):
        with pytest.raises(ValueError, match="both auth and credentials"):
            PaginatedAPIDataset(
                url=BASE_URL,
                credentials=("user", "pass"),
                load_args={"auth": ("user", "pass")},
            )

    @pytest.mark.parametrize(
        "next_link",
        [
            "http://other.example.com/api/items?page=2",
            "https://example.com/api/items?page=2",
            "http://example.com:8080/api/items?page=2",
        ],
    )
    def test_next_link_to_another_host_raises(self, requests_mock, next_link):
        requests_mock.get(BASE_URL, json={"next": next_link})
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")
        pages = dataset.load()

        next(pages)
        with pytest.raises(DatasetError, match="different host"):
            next(pages)
        assert requests_mock.call_count == 1

    def test_next_link_with_explicit_default_port_is_followed(self, requests_mock):
        requests_mock.get(BASE_URL, json={"next": "http://example.com:80/api/next"})
        requests_mock.get("http://example.com:80/api/next", json={})
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        assert len(list(dataset.load())) == 2

    def test_pagination_loop_raises(self, requests_mock):
        requests_mock.get(BASE_URL, json={"next": PAGE_2_URL})
        requests_mock.get(PAGE_2_URL, json={"next": BASE_URL})
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        with pytest.raises(DatasetError, match="Pagination loop detected"):
            list(dataset.load())

    def test_http_error_raises(self, requests_mock):
        requests_mock.get(BASE_URL, json={"next": PAGE_2_URL})
        requests_mock.get(PAGE_2_URL, status_code=429, reason="Too Many Requests")
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        with pytest.raises(DatasetError, match="Failed to fetch page"):
            list(dataset.load())

    def test_connection_error_raises(self, requests_mock):
        requests_mock.get(BASE_URL, exc=requests.exceptions.ConnectionError)
        dataset = PaginatedAPIDataset(url=BASE_URL)

        with pytest.raises(DatasetError, match="Failed to connect"):
            list(dataset.load())

    def test_non_json_page_with_next_url_path_raises(self, requests_mock):
        requests_mock.get(BASE_URL, text="not json")
        dataset = PaginatedAPIDataset(url=BASE_URL, next_url_path="next")

        with pytest.raises(DatasetError, match="is not JSON"):
            list(dataset.load())

    def test_save_raises(self):
        dataset = PaginatedAPIDataset(url=BASE_URL)

        with pytest.raises(DatasetError, match="not supported"):
            dataset.save(["data"])

    def test_describe_hides_credentials(self):
        dataset = PaginatedAPIDataset(
            url=BASE_URL,
            next_url_path="next",
            max_pages=3,
            load_args={"timeout": 30},
            credentials=("user", "secret"),
        )

        description = str(dataset)

        assert BASE_URL in description
        assert "max_pages=3" in description
        assert "secret" not in description
