import base64
import json
import pickle
import socket
from typing import Any

import pytest
import requests
from kedro.io.core import DatasetError
from kedro.io.memory_dataset import MemoryDataset
from requests.auth import HTTPBasicAuth

from kedro_datasets.api import APIDataset

POSSIBLE_METHODS = ["GET", "OPTIONS", "HEAD", "POST", "PUT", "PATCH", "DELETE"]
SAVE_METHODS = ["POST", "PUT"]

TEST_URL = "http://example.com/api/test"
TEST_TEXT_RESPONSE_DATA = "This is a response."
TEST_JSON_REQUEST_DATA = [{"key": "value"}]
TEST_JSON_RESPONSE_DATA = [{"key": "value"}]

TEST_PARAMS = {"param": "value"}
TEST_URL_WITH_PARAMS = TEST_URL + "?param=value"
TEST_METHOD = "GET"
TEST_HEADERS = {"key": "value"}

TEST_SAVE_DATA = [{"key1": "info1", "key2": "info2"}]


class TestAPIDataset:
    @pytest.mark.parametrize("method", POSSIBLE_METHODS)
    def test_request_method(self, requests_mock, method):
        if method in ["OPTIONS", "HEAD", "PATCH", "DELETE"]:
            with pytest.raises(
                ValueError,
                match="Only GET, POST and PUT methods are supported",
            ):
                APIDataset(url=TEST_URL, method=method)

        else:
            api_dataset = APIDataset(url=TEST_URL, method=method)

            requests_mock.register_uri(method, TEST_URL, text=TEST_TEXT_RESPONSE_DATA)

            if method == "GET":
                response = api_dataset.load()
                assert response.text == TEST_TEXT_RESPONSE_DATA
            else:
                with pytest.raises(
                    DatasetError, match="Only GET method is supported for load"
                ):
                    api_dataset.load()

    @pytest.mark.parametrize(
        "parameters_in, url_postfix",
        [
            ({"param": "value"}, "?param=value"),
            (bytes("a=1", "latin-1"), "?a=1"),
        ],
    )
    def test_params_in_request(self, requests_mock, parameters_in, url_postfix):
        api_dataset = APIDataset(
            url=TEST_URL, method=TEST_METHOD, load_args={"params": parameters_in}
        )
        requests_mock.register_uri(
            TEST_METHOD, TEST_URL + url_postfix, text=TEST_TEXT_RESPONSE_DATA
        )

        response = api_dataset.load()
        assert isinstance(response, requests.Response)
        assert response.text == TEST_TEXT_RESPONSE_DATA

    def test_json_in_request(self, requests_mock):
        api_dataset = APIDataset(
            url=TEST_URL,
            method=TEST_METHOD,
            load_args={"json": TEST_JSON_REQUEST_DATA},
        )
        requests_mock.register_uri(TEST_METHOD, TEST_URL)

        response = api_dataset.load()
        assert response.request.json() == TEST_JSON_REQUEST_DATA

    def test_headers_in_request(self, requests_mock):
        api_dataset = APIDataset(
            url=TEST_URL, method=TEST_METHOD, load_args={"headers": TEST_HEADERS}
        )
        requests_mock.register_uri(TEST_METHOD, TEST_URL, headers={"pan": "cake"})

        response = api_dataset.load()

        assert response.request.headers["key"] == "value"
        assert response.headers["pan"] == "cake"

    def test_api_cookies(self, requests_mock):
        api_dataset = APIDataset(
            url=TEST_URL, method=TEST_METHOD, load_args={"cookies": {"pan": "cake"}}
        )
        requests_mock.register_uri(TEST_METHOD, TEST_URL, text="text")

        response = api_dataset.load()
        assert response.request.headers["Cookie"] == "pan=cake"

    def test_credentials_auth_error(self):
        """
        If ``auth`` in ``load_args`` and ``credentials`` are both provided,
        the constructor should raise a ValueError.
        """
        with pytest.raises(ValueError, match="both auth and credentials"):
            APIDataset(
                url=TEST_URL, method=TEST_METHOD, load_args={"auth": []}, credentials={}
            )

    def test_load_args_not_modified(self):
        """Creating a dataset should not change the ``load_args`` passed by the user."""
        load_args = {"auth": ["john", "doe"], "timeout": [1, 2]}
        APIDataset(url=TEST_URL, method=TEST_METHOD, load_args=load_args)
        assert load_args == {"auth": ["john", "doe"], "timeout": [1, 2]}

    @staticmethod
    def _basic_auth(username, password):
        encoded = base64.b64encode(f"{username}:{password}".encode("latin-1"))
        return f"Basic {encoded.decode('latin-1')}"

    @pytest.mark.parametrize(
        "auth_kwarg",
        [
            {"load_args": {"auth": ("john", "doe")}},
            {"load_args": {"auth": ["john", "doe"]}},
            {"load_args": {"auth": HTTPBasicAuth("john", "doe")}},
            {"credentials": ("john", "doe")},
            {"credentials": ["john", "doe"]},
            {"credentials": HTTPBasicAuth("john", "doe")},
        ],
    )
    def test_auth_sequence(self, requests_mock, auth_kwarg):
        api_dataset = APIDataset(url=TEST_URL, method=TEST_METHOD, **auth_kwarg)
        requests_mock.register_uri(
            TEST_METHOD,
            TEST_URL,
            text=TEST_TEXT_RESPONSE_DATA,
        )

        response = api_dataset.load()
        assert isinstance(response, requests.Response)
        assert response.request.headers["Authorization"] == TestAPIDataset._basic_auth(
            "john", "doe"
        )
        assert response.text == TEST_TEXT_RESPONSE_DATA

    @pytest.mark.parametrize(
        "timeout_in, timeout_out",
        [
            (1, 1),
            ((1, 2), (1, 2)),
            ([1, 2], (1, 2)),
        ],
    )
    def test_api_timeout(self, requests_mock, timeout_in, timeout_out):
        api_dataset = APIDataset(
            url=TEST_URL, method=TEST_METHOD, load_args={"timeout": timeout_in}
        )
        requests_mock.register_uri(TEST_METHOD, TEST_URL)
        response = api_dataset.load()
        assert response.request.timeout == timeout_out

    def test_stream(self, requests_mock):
        text = "I am being streamed."

        api_dataset = APIDataset(
            url=TEST_URL, method=TEST_METHOD, load_args={"stream": True}
        )

        requests_mock.register_uri(TEST_METHOD, TEST_URL, text=text)

        response = api_dataset.load()
        assert isinstance(response, requests.Response)
        assert response.request.stream

        chunks = list(response.iter_content(chunk_size=2, decode_unicode=True))
        assert chunks == ["I ", "am", " b", "ei", "ng", " s", "tr", "ea", "me", "d."]

    def test_proxy(self, requests_mock):
        api_dataset = APIDataset(
            url="ftp://example.com/api/test",
            method=TEST_METHOD,
            load_args={"proxies": {"ftp": "ftp://127.0.0.1:3000"}},
        )
        requests_mock.register_uri(
            TEST_METHOD,
            "ftp://example.com/api/test",
        )

        response = api_dataset.load()
        assert response.request.proxies.get("ftp") == "ftp://127.0.0.1:3000"

    @pytest.mark.parametrize(
        "cert_in, cert_out",
        [
            (("cert.pem", "privkey.pem"), ("cert.pem", "privkey.pem")),
            (["cert.pem", "privkey.pem"], ("cert.pem", "privkey.pem")),
            ("some/path/to/file.pem", "some/path/to/file.pem"),
            (None, None),
        ],
    )
    def test_certs(self, requests_mock, cert_in, cert_out):
        api_dataset = APIDataset(
            url=TEST_URL, method=TEST_METHOD, load_args={"cert": cert_in}
        )
        requests_mock.register_uri(TEST_METHOD, TEST_URL)
        response = api_dataset.load()
        assert response.request.cert == cert_out

    def test_exists_http_error(self, requests_mock):
        """
        In case of an unexpected HTTP error,
        ``exists()`` should not silently catch it.
        """
        api_dataset = APIDataset(
            url=TEST_URL,
            method=TEST_METHOD,
            load_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
        )
        requests_mock.register_uri(
            TEST_METHOD,
            TEST_URL_WITH_PARAMS,
            headers=TEST_HEADERS,
            text="Nope, not found",
            status_code=requests.codes.FORBIDDEN,
        )
        with pytest.raises(DatasetError, match="Failed to fetch data"):
            api_dataset.exists()

    def test_exists_ok(self, requests_mock):
        """
        If the file actually exists and server responds 200,
        ``exists()`` should return True
        """
        api_dataset = APIDataset(
            url=TEST_URL,
            method=TEST_METHOD,
            load_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
        )
        requests_mock.register_uri(
            TEST_METHOD,
            TEST_URL_WITH_PARAMS,
            headers=TEST_HEADERS,
            text=TEST_TEXT_RESPONSE_DATA,
        )

        assert api_dataset.exists()

    def test_exists_false_for_post_method(self, requests_mock):
        """
        For non-GET requests, ``exists()`` should return False
        and should not execute the HTTP request.
        """
        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            save_args={"headers": TEST_HEADERS},
        )

        assert not api_dataset.exists()

    def test_http_error(self, requests_mock):
        api_dataset = APIDataset(
            url=TEST_URL,
            method=TEST_METHOD,
            load_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
        )
        requests_mock.register_uri(
            TEST_METHOD,
            TEST_URL_WITH_PARAMS,
            headers=TEST_HEADERS,
            text="Nope, not found",
            status_code=requests.codes.FORBIDDEN,
        )

        with pytest.raises(DatasetError, match="Failed to fetch data"):
            api_dataset.load()

    def test_socket_error(self, requests_mock):
        api_dataset = APIDataset(
            url=TEST_URL,
            method=TEST_METHOD,
            load_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
        )
        requests_mock.register_uri(TEST_METHOD, TEST_URL_WITH_PARAMS, exc=socket.error)

        with pytest.raises(DatasetError, match="Failed to connect"):
            api_dataset.load()

    @pytest.mark.parametrize("method", POSSIBLE_METHODS)
    @pytest.mark.parametrize(
        "data",
        [TEST_SAVE_DATA, json.dumps(TEST_SAVE_DATA)],
        ids=["data_as_dict", "data_as_json_string"],
    )
    def test_successful_save(self, requests_mock, method, data):
        """
        When we want to save some data on a server
        Given an APIDataset class
        Then check that the response is OK and the sent data is in the correct form.
        """

        def json_callback(request: requests.Request, context: Any) -> dict:
            """Callback that sends back the json."""
            return request.json()

        if method in ["PUT", "POST"]:
            api_dataset = APIDataset(
                url=TEST_URL,
                method=method,
                save_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
            )
            requests_mock.register_uri(
                method,
                TEST_URL_WITH_PARAMS,
                headers=TEST_HEADERS,
                status_code=requests.codes.ok,
                json=json_callback,
            )
            response = api_dataset.save.__wrapped__(api_dataset, data)
            assert isinstance(response, requests.Response)
            assert response.json() == TEST_SAVE_DATA

        elif method == "GET":
            api_dataset = APIDataset(
                url=TEST_URL,
                method=method,
                save_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
            )
            with pytest.raises(DatasetError, match="Use PUT or POST methods for save"):
                api_dataset.save.__wrapped__(api_dataset, TEST_SAVE_DATA)
        else:
            with pytest.raises(
                ValueError,
                match="Only GET, POST and PUT methods are supported",
            ):
                APIDataset(url=TEST_URL, method=method)

    @pytest.mark.parametrize("save_methods", SAVE_METHODS)
    def test_successful_save_with_json(self, requests_mock, save_methods):
        """
        When we want to save with json parameters
        Given an APIDataset class
        Then check we get a response
        """

        def json_callback(request: requests.Request, context: Any) -> dict:
            """Callback that sends back the json."""
            return request.json()

        api_dataset = APIDataset(
            url=TEST_URL,
            method=save_methods,
            save_args={"json": TEST_JSON_RESPONSE_DATA, "headers": TEST_HEADERS},
        )
        requests_mock.register_uri(
            save_methods,
            TEST_URL,
            headers=TEST_HEADERS,
            json=json_callback,
        )
        response_list = api_dataset.save.__wrapped__(api_dataset, TEST_SAVE_DATA)
        assert isinstance(response_list, requests.Response)
        # check that the data was sent in the correct format
        assert response_list.json() == TEST_SAVE_DATA

        response_dict = api_dataset.save.__wrapped__(api_dataset, {"item1": "key1"})
        assert isinstance(response_dict, requests.Response)
        assert response_dict.json() == {"item1": "key1"}

        response_json = api_dataset.save.__wrapped__(api_dataset, TEST_SAVE_DATA[0])
        assert isinstance(response_json, requests.Response)
        assert response_json.json() == TEST_SAVE_DATA[0]

    @pytest.mark.parametrize("save_methods", SAVE_METHODS)
    def test_save_http_error(self, requests_mock, save_methods):
        api_dataset = APIDataset(
            url=TEST_URL,
            method=save_methods,
            save_args={"params": TEST_PARAMS, "headers": TEST_HEADERS, "chunk_size": 2},
        )
        requests_mock.register_uri(
            save_methods,
            TEST_URL_WITH_PARAMS,
            headers=TEST_HEADERS,
            text="Nope, not found",
            status_code=requests.codes.FORBIDDEN,
        )

        with pytest.raises(DatasetError, match="Failed to send data"):
            api_dataset.save(TEST_SAVE_DATA)

        with pytest.raises(DatasetError, match="Failed to send data"):
            api_dataset.save(TEST_SAVE_DATA[0])

    @pytest.mark.parametrize("save_methods", SAVE_METHODS)
    def test_save_socket_error(self, requests_mock, save_methods):
        api_dataset = APIDataset(
            url=TEST_URL,
            method=save_methods,
            save_args={"params": TEST_PARAMS, "headers": TEST_HEADERS},
        )
        requests_mock.register_uri(save_methods, TEST_URL_WITH_PARAMS, exc=socket.error)

        with pytest.raises(
            DatasetError, match="Failed to connect to the remote server"
        ):
            api_dataset.save(TEST_SAVE_DATA)

        with pytest.raises(
            DatasetError, match="Failed to connect to the remote server"
        ):
            api_dataset.save(TEST_SAVE_DATA[0])


class TestAPIDatasetResponseDataset:
    """Test suite for the wrapped dataset response storage feature."""

    def test_response_dataset_with_json(self, requests_mock, tmp_path):
        """
        When saving a POST request with JSONDataset response storage,
        The API response should be stored in the dataset.
        """
        response_data = {"result": "success", "data": [1, 2, 3]}
        json_file = tmp_path / "response.json"

        def json_callback(request: requests.Request, context: Any) -> dict:
            return response_data

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            save_args={"headers": TEST_HEADERS},
            response_dataset={"type": "json.JSONDataset", "filepath": str(json_file)},
        )
        requests_mock.register_uri(
            "POST",
            TEST_URL,
            json=json_callback,
            headers=TEST_HEADERS,
        )

        # Save data
        response = api_dataset.save.__wrapped__(api_dataset, {"input": "data"})
        assert isinstance(response, requests.Response)
        assert response.json() == response_data

        # Verify the response was stored in the response dataset
        assert json_file.exists()
        with open(json_file) as f:
            stored_data = json.load(f)
        assert stored_data == response_data

    def test_response_dataset_with_text(self, requests_mock, tmp_path):
        """
        When saving a PUT request with TextDataset response storage,
        The API response should be stored as text.
        """
        response_text = "Operation completed successfully"
        text_file = tmp_path / "response.txt"

        api_dataset = APIDataset(
            url=TEST_URL,
            method="PUT",
            save_args={"headers": TEST_HEADERS},
            response_dataset={"type": "text.TextDataset", "filepath": str(text_file)},
        )
        requests_mock.register_uri(
            "PUT",
            TEST_URL,
            text=response_text,
            headers=TEST_HEADERS,
        )

        # Save data
        response = api_dataset.save.__wrapped__(api_dataset, {"update": "payload"})
        assert isinstance(response, requests.Response)
        assert response.text == response_text

        # Verify the response was stored in the response dataset
        assert text_file.exists()
        with open(text_file) as f:
            stored_data = f.read()
        assert stored_data == response_text

    def test_response_dataset_with_pickle(self, requests_mock, tmp_path):
        """
        When saving with PickleDataset response storage,
        The full API Response object should be stored.
        """
        response_data = {"status": "ok", "message": "Data processed"}
        pickle_file = tmp_path / "response.pkl"

        def json_callback(request: requests.Request, context: Any) -> dict:
            return response_data

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            response_dataset={
                "type": "pickle.PickleDataset",
                "filepath": str(pickle_file),
            },
        )
        requests_mock.register_uri(
            "POST",
            TEST_URL,
            json=json_callback,
        )

        # Save data
        response = api_dataset.save.__wrapped__(api_dataset, {"test": "data"})
        assert isinstance(response, requests.Response)

        # Verify the response was stored in the response dataset
        assert pickle_file.exists()
        with open(pickle_file, "rb") as f:
            stored_response = pickle.load(f)
        assert isinstance(stored_response, requests.Response)

    def test_wrapped_dataset_with_memory_extension(self, requests_mock):
        """
        When saving with MemoryDataset response storage,
        The full API Response object should be stored in memory.
        """
        response_data = {"stored": "in_memory"}

        def json_callback(request: requests.Request, context: Any) -> dict:
            return response_data

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            response_dataset={"type": "kedro.io.MemoryDataset"},
        )
        requests_mock.register_uri(
            "POST",
            TEST_URL,
            json=json_callback,
        )

        # Save data
        response = api_dataset.save.__wrapped__(api_dataset, {"test": "data"})
        assert isinstance(response, requests.Response)

        # Retrieve from memory dataset to verify it was stored
        loaded_response = api_dataset.get_last_response()
        assert isinstance(loaded_response, requests.Response)

    def test_load_from_response_dataset_json(self, requests_mock, tmp_path):
        """
        When loading with POST method and response_dataset configured,
        Should return the data from the response dataset.
        """
        stored_data = {"cached": "response", "value": 42}
        json_file = tmp_path / "response.json"

        # Pre-create the JSON file
        with open(json_file, "w") as f:
            json.dump(stored_data, f)

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            response_dataset={"type": "json.JSONDataset", "filepath": str(json_file)},
        )

        # Load should return the data from response dataset
        loaded_data = api_dataset.get_last_response()
        assert loaded_data == stored_data

    def test_get_last_response_without_response_dataset_raises(self):
        """
        get_last_response() should raise DatasetError
        when no response_dataset is configured.
        """
        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
        )

        with pytest.raises(DatasetError, match="No response_dataset configured"):
            api_dataset.get_last_response()

    def test_no_response_dataset_save_returns_response(self, requests_mock):
        """
        When saving without response_dataset configuration,
        Should return the response without storing it.
        """

        def json_callback(request: requests.Request, context: Any) -> dict:
            return {"result": "ok"}

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            save_args={"headers": TEST_HEADERS},
        )
        requests_mock.register_uri(
            "POST",
            TEST_URL,
            json=json_callback,
            headers=TEST_HEADERS,
        )

        response = api_dataset.save.__wrapped__(api_dataset, TEST_SAVE_DATA)
        assert isinstance(response, requests.Response)
        assert response.json() == {"result": "ok"}

    def test_response_dataset_with_unknown_type(self, tmp_path):
        """
        When using an unknown dataset type,
        Should raise a DatasetError during initialization.
        """
        with pytest.raises(DatasetError):
            APIDataset(
                url=TEST_URL,
                method="POST",
                response_dataset={"type": "nonexistent.FakeDataset"},
            )

    def test_describe_with_response_dataset(self, requests_mock, tmp_path):
        """
        When describing an APIDataset with response_dataset,
        The description should include response dataset info.
        """
        json_file = tmp_path / "response.json"

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            response_dataset={"type": "json.JSONDataset", "filepath": str(json_file)},
        )
        requests_mock.register_uri("POST", TEST_URL, json={})

        description = api_dataset._describe()
        assert "url" in description
        assert "method" in description
        assert "response_dataset" in description

    def test_save_with_chunks_and_response_dataset(self, requests_mock, tmp_path):
        """
        When saving chunked data with response_dataset,
        Only the final response should be stored.
        """
        response_data = {"processed": True}
        json_file = tmp_path / "response.json"

        def json_callback(request: requests.Request, context: Any) -> dict:
            return response_data

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            save_args={"chunk_size": 2},
            response_dataset={"type": "json.JSONDataset", "filepath": str(json_file)},
        )
        requests_mock.register_uri(
            "POST",
            TEST_URL,
            json=json_callback,
        )

        # Save a list that will be chunked (3 items with chunk_size=2 = 2 requests)
        chunked_data = [{"id": 1}, {"id": 2}, {"id": 3}]
        response = api_dataset.save.__wrapped__(api_dataset, chunked_data)
        assert isinstance(response, requests.Response)

        # Verify the final response was stored
        assert json_file.exists()
        with open(json_file) as f:
            stored_data = json.load(f)
        assert stored_data == response_data

    def test_response_dataset_with_dataset_class(self, requests_mock):
        """
        When response_dataset is provided as a dataset class (advanced usage),
        The API response should be stored according to the dataset behavior.
        """
        response_data = {"advanced": "usage"}

        def json_callback(request: requests.Request, context: Any) -> dict:
            return response_data

        api_dataset = APIDataset(
            url=TEST_URL,
            method="POST",
            response_dataset=MemoryDataset,  # dataset class, not string or dict
        )

        requests_mock.register_uri(
            "POST",
            TEST_URL,
            json=json_callback,
        )

        # Save data
        response = api_dataset.save.__wrapped__(api_dataset, {"input": "data"})
        assert isinstance(response, requests.Response)

        # Verify stored response
        stored_response = api_dataset.get_last_response()
        assert isinstance(stored_response, requests.Response)
        assert stored_response.json() == response_data


class TestAPIDatasetSendIndividually:
    """Test suite for the send_individually feature."""

    @pytest.fixture
    def mock_json_echo(self, requests_mock):
        """Fixture to mock API saving and record the request history."""
        request_history = []

        def json_callback(request: requests.Request, context: Any) -> dict:
            """Store request and return it."""
            data = request.json()
            request_history.append(data)
            return data

        for method in SAVE_METHODS:
            requests_mock.register_uri(
                method,
                TEST_URL,
                json=json_callback,
            )
        return request_history

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_true_sends_each_item(self, mock_json_echo, method):
        """
        When send_individually=True with a list of items,
        Each item should be sent as a separate request.
        """
        items = [{"id": 1, "name": "item1"}, {"id": 2, "name": "item2"}]

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": True},
        )

        # Save list of items
        response = api_dataset.save.__wrapped__(api_dataset, items)

        # Verify response is from the last item
        assert isinstance(response, requests.Response)
        assert response.json() == items[-1]

        # Verify each item was sent individually (not as a list)
        assert len(mock_json_echo) == len(items)
        assert mock_json_echo[0] == items[0]
        assert mock_json_echo[1] == items[1]

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_false_uses_chunking(self, mock_json_echo, method):
        """
        When send_individually=False (default) with a list of items,
        Items should be sent as chunks according to chunk_size.
        """
        items = [
            {"id": 1, "name": "item1"},
            {"id": 2, "name": "item2"},
            {"id": 3, "name": "item3"},
        ]

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": False, "chunk_size": 2},
        )

        # Save list of items
        api_dataset.save.__wrapped__(api_dataset, items)

        # Verify response is from the last chunk
        assert mock_json_echo[-1] == [items[2]]

        # Verify items were sent as chunks
        assert len(mock_json_echo) == 2
        assert mock_json_echo[0] == items[:2]  # First chunk: items 1-2
        assert mock_json_echo[1] == items[2:]  # Second chunk: item 3

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_default_false(self, mock_json_echo, method):
        """
        When send_individually is not specified,
        Default behavior should be chunking (send_individually=False).
        """
        items = [{"id": 1}, {"id": 2}]

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"chunk_size": 1},
        )

        api_dataset.save.__wrapped__(api_dataset, items)

        # Verify items were sent as chunks (not individually)
        assert len(mock_json_echo) == len(items)
        assert mock_json_echo[0] == [items[0]]  # First chunk as list
        assert mock_json_echo[1] == [items[1]]  # Second chunk as list

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_with_single_item(self, mock_json_echo, method):
        """
        When send_individually=True with a single item list,
        The item should be sent individually.
        """
        items = [{"id": 1, "data": "single"}]

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": True},
        )

        response = api_dataset.save.__wrapped__(api_dataset, items)

        assert isinstance(response, requests.Response)
        assert len(mock_json_echo) == 1
        assert mock_json_echo[0] == items[0]

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_with_empty_list(self, mock_json_echo, method):
        """
        When send_individually=True with an empty list,
        A DatasetError should be raised.
        """
        items = []

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": True},
        )

        # Empty list with send_individually=True should raise DatasetError now
        with pytest.raises(
            DatasetError, match="Cannot save an empty list with send_individually=True."
        ):
            api_dataset.save.__wrapped__(api_dataset, items)

        # No requests should be made for empty list
        assert len(mock_json_echo) == 0

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_with_dict_data(self, mock_json_echo, method):
        """
        When send_individually=True but data is a dict (not a list),
        The dict should be sent as-is.
        """
        data = {"id": 1, "name": "single_item"}

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": True},
        )

        api_dataset.save.__wrapped__(api_dataset, data)

        # Dict data should still be sent as a single request
        assert len(mock_json_echo) == 1
        assert mock_json_echo[0] == data

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_takes_precedence_over_chunk_size(
        self, mock_json_echo, method
    ):
        """
        When both send_individually=True and chunk_size are specified,
        send_individually should take precedence.
        """
        items = [
            {"id": 1},
            {"id": 2},
            {"id": 3},
            {"id": 4},
        ]

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": True, "chunk_size": 2},
        )

        api_dataset.save.__wrapped__(api_dataset, items)

        # All items should be sent individually (not chunked by 2)
        assert len(mock_json_echo) == len(items)
        for i, req_data in enumerate(mock_json_echo):
            assert req_data == items[i]

    @pytest.mark.parametrize("method", SAVE_METHODS)
    def test_send_individually_with_response_dataset(
        self, requests_mock, tmp_path, method
    ):
        """
        When send_individually=True with response_dataset configured,
        Only the final response should be stored.
        """
        items = [
            {"id": 1, "action": "create"},
            {"id": 2, "action": "create"},
            {"id": 3, "action": "create"},
        ]
        json_file = tmp_path / "response.json"
        response_data = {"status": "all_created", "count": 3}

        def json_callback(request: requests.Request, context: Any) -> dict:
            return response_data

        requests_mock.register_uri(
            method,
            TEST_URL,
            json=json_callback,
        )

        api_dataset = APIDataset(
            url=TEST_URL,
            method=method,
            save_args={"send_individually": True},
            response_dataset={"type": "json.JSONDataset", "filepath": str(json_file)},
        )

        response = api_dataset.save.__wrapped__(api_dataset, items)

        # Verify response is the last one
        assert response.json() == response_data

        # Verify the final response was stored
        assert json_file.exists()
        with open(json_file) as f:
            stored_data = json.load(f)
        assert stored_data == response_data


def test_save_empty_list_chunked():
    """Test that saving an empty list in chunked mode raises a DatasetError."""
    dataset = APIDataset(url="http://example.com/api", method="POST")

    with pytest.raises(DatasetError, match="Cannot save an empty list."):
        dataset.save([])
