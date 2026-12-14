# Copyright 2021 Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License"). You
# may not use this file except in compliance with the License. A copy of
# the License is located at
#
# http://aws.amazon.com/apache2.0/
#
# or in the "license" file accompanying this file. This file is
# distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF
# ANY KIND, either express or implied. See the License for the specific
# language governing permissions and limitations under the License.
import io
import threading
from concurrent.futures import Future

import pytest
from botocore.credentials import Credentials, ReadOnlyCredentials
from botocore.exceptions import (
    ClientError,
    InvalidConfigError,
    InvalidRegionError,
    NoCredentialsError,
)
from botocore.session import Session

from s3transfer.exceptions import TransferNotDoneError
from s3transfer.utils import CallArgs
from tests import HAS_CRT, FileCreator, mock, requires_crt, unittest

if HAS_CRT:
    import awscrt.auth
    import awscrt.exceptions
    import awscrt.s3

    import s3transfer.crt


requires_crt_pytest = pytest.mark.skipif(
    not HAS_CRT, reason="Test requires awscrt to be installed."
)


@pytest.fixture
def mock_crt_process_lock(monkeypatch):
    # The process lock is cached at the module layer whenever the
    # cross process lock is successfully acquired. This patch ensures that
    # test cases will start off with no previously cached process lock and
    # if a cross process is instantiated/acquired it will be the mock that
    # can be used for controlling lock behavior.
    monkeypatch.setattr('s3transfer.crt.CRT_S3_PROCESS_LOCK', None)
    with mock.patch('awscrt.s3.CrossProcessLock', spec=True) as mock_lock:
        yield mock_lock


@pytest.fixture
def mock_s3_crt_client():
    with mock.patch('s3transfer.crt.S3Client', spec=True) as mock_client:
        yield mock_client


@pytest.fixture
def mock_get_recommended_throughput_target_gbps():
    with mock.patch(
        'awscrt.s3.get_recommended_throughput_target_gbps'
    ) as mock_get_target_gbps:
        yield mock_get_target_gbps


class CustomFutureException(Exception):
    pass


@requires_crt_pytest
class TestCRTProcessLock:
    def test_acquire_crt_s3_process_lock(self, mock_crt_process_lock):
        lock = s3transfer.crt.acquire_crt_s3_process_lock('app-name')
        assert lock is s3transfer.crt.CRT_S3_PROCESS_LOCK
        assert lock is mock_crt_process_lock.return_value
        mock_crt_process_lock.assert_called_once_with('app-name')
        mock_crt_process_lock.return_value.acquire.assert_called_once_with()

    def test_unable_to_acquire_lock_returns_none(self, mock_crt_process_lock):
        mock_crt_process_lock.return_value.acquire.side_effect = RuntimeError
        assert s3transfer.crt.acquire_crt_s3_process_lock('app-name') is None
        assert s3transfer.crt.CRT_S3_PROCESS_LOCK is None
        mock_crt_process_lock.assert_called_once_with('app-name')
        mock_crt_process_lock.return_value.acquire.assert_called_once_with()

    def test_multiple_acquires_return_same_lock(self, mock_crt_process_lock):
        lock = s3transfer.crt.acquire_crt_s3_process_lock('app-name')
        assert s3transfer.crt.acquire_crt_s3_process_lock('app-name') is lock
        assert lock is s3transfer.crt.CRT_S3_PROCESS_LOCK

        # The process lock should have only been instantiated and acquired once
        mock_crt_process_lock.assert_called_once_with('app-name')
        mock_crt_process_lock.return_value.acquire.assert_called_once_with()


@requires_crt()
class TestBotocoreCRTRequestSerializer(unittest.TestCase):
    def setUp(self):
        self.region = 'us-west-2'
        self.session = Session()
        self.session.set_config_variable('region', self.region)
        self.request_serializer = s3transfer.crt.BotocoreCRTRequestSerializer(
            self.session
        )
        self.bucket = "test_bucket"
        self.key = "test_key"
        self.files = FileCreator()
        self.filename = self.files.create_file('myfile', 'my content')
        self.expected_path = "/" + self.bucket + "/" + self.key
        self.expected_host = f"s3.{self.region}.amazonaws.com"

    def tearDown(self):
        self.files.remove_all()

    def test_upload_request(self):
        callargs = CallArgs(
            bucket=self.bucket,
            key=self.key,
            fileobj=self.filename,
            extra_args={},
            subscribers=[],
        )
        coordinator = s3transfer.crt.CRTTransferCoordinator()
        future = s3transfer.crt.CRTTransferFuture(
            s3transfer.crt.CRTTransferMeta(call_args=callargs), coordinator
        )
        crt_request = self.request_serializer.serialize_http_request(
            "put_object", future
        )
        self.assertEqual("PUT", crt_request.method)
        self.assertEqual(self.expected_path, crt_request.path)
        self.assertEqual(self.expected_host, crt_request.headers.get("host"))
        self.assertIsNone(crt_request.headers.get("Authorization"))

    def test_download_request(self):
        callargs = CallArgs(
            bucket=self.bucket,
            key=self.key,
            fileobj=self.filename,
            extra_args={},
            subscribers=[],
        )
        coordinator = s3transfer.crt.CRTTransferCoordinator()
        future = s3transfer.crt.CRTTransferFuture(
            s3transfer.crt.CRTTransferMeta(call_args=callargs), coordinator
        )
        crt_request = self.request_serializer.serialize_http_request(
            "get_object", future
        )
        self.assertEqual("GET", crt_request.method)
        self.assertEqual(self.expected_path, crt_request.path)
        self.assertEqual(self.expected_host, crt_request.headers.get("host"))
        self.assertIsNone(crt_request.headers.get("Authorization"))

    def test_delete_request(self):
        callargs = CallArgs(
            bucket=self.bucket, key=self.key, extra_args={}, subscribers=[]
        )
        coordinator = s3transfer.crt.CRTTransferCoordinator()
        future = s3transfer.crt.CRTTransferFuture(
            s3transfer.crt.CRTTransferMeta(call_args=callargs), coordinator
        )
        crt_request = self.request_serializer.serialize_http_request(
            "delete_object", future
        )
        self.assertEqual("DELETE", crt_request.method)
        self.assertEqual(self.expected_path, crt_request.path)
        self.assertEqual(self.expected_host, crt_request.headers.get("host"))
        self.assertIsNone(crt_request.headers.get("Authorization"))

    def _create_crt_response_error(
        self, status_code, body, operation_name=None
    ):
        return awscrt.s3.S3ResponseError(
            code=14343,
            name='AWS_ERROR_S3_INVALID_RESPONSE_STATUS',
            message='Invalid response status from request',
            status_code=status_code,
            headers=[
                ('x-amz-request-id', 'QSJHJJZR2EDYD4GQ'),
                (
                    'x-amz-id-2',
                    'xDbgdKdvYZTjgpOTzm7yNP2JPrOQl+eaQvUkFdOjdJoWkIC643fgHxdsHpUKvVAfjKf5F6otEYA=',
                ),
                ('Content-Type', 'application/xml'),
                ('Transfer-Encoding', 'chunked'),
                ('Date', 'Fri, 10 Nov 2023 23:22:47 GMT'),
                ('Server', 'AmazonS3'),
            ],
            body=body,
            operation_name=operation_name,
        )

    def test_translate_get_object_404(self):
        body = (
            b'<?xml version="1.0" encoding="UTF-8"?>\n<Error>'
            b'<Code>NoSuchKey</Code>'
            b'<Message>The specified key does not exist.</Message>'
            b'<Key>obviously-no-such-key.txt</Key>'
            b'<RequestId>SBJ7ZQY03N1WDW9T</RequestId>'
            b'<HostId>SomeHostId</HostId></Error>'
        )
        crt_exc = self._create_crt_response_error(404, body, 'GetObject')
        boto_err = self.request_serializer.translate_crt_exception(crt_exc)
        self.assertIsInstance(
            boto_err, self.session.create_client('s3').exceptions.NoSuchKey
        )

    def test_translate_head_object_404(self):
        # There's no body in a HEAD response, so we can't map it to a modeled S3 exception.
        # But it should still map to a botocore ClientError
        body = None
        crt_exc = self._create_crt_response_error(
            404, body, operation_name='HeadObject'
        )
        boto_err = self.request_serializer.translate_crt_exception(crt_exc)
        self.assertIsInstance(boto_err, ClientError)

    def test_translate_unknown_operation_404(self):
        body = None
        crt_exc = self._create_crt_response_error(404, body)
        boto_err = self.request_serializer.translate_crt_exception(crt_exc)
        self.assertIsInstance(boto_err, ClientError)

    def _create_redirect_error(
        self,
        status_code=301,
        body=None,
        operation_name='GetObject',
        region=None,
    ):
        if body is None:
            body = b'<Error><Code>PermanentRedirect</Code></Error>'
        headers = [] if region is None else [('x-amz-bucket-region', region)]
        return awscrt.s3.S3ResponseError(
            code=14343,
            name='AWS_ERROR_S3_INVALID_RESPONSE_STATUS',
            message='Invalid response status from request',
            status_code=status_code,
            headers=headers,
            body=body,
            operation_name=operation_name,
        )

    def _serialize_get_object(self):
        callargs = CallArgs(
            bucket=self.bucket,
            key=self.key,
            fileobj=self.filename,
            extra_args={},
            subscribers=[],
        )
        future = s3transfer.crt.CRTTransferFuture(
            s3transfer.crt.CRTTransferMeta(call_args=callargs),
            s3transfer.crt.CRTTransferCoordinator(),
        )
        return self.request_serializer.serialize_http_request(
            'get_object', future
        )

    def test_does_not_modify_client_kwargs(self):
        client_kwargs = {'region_name': self.region}
        s3transfer.crt.BotocoreCRTRequestSerializer(
            self.session, client_kwargs
        )
        self.assertEqual(client_kwargs, {'region_name': self.region})

    def test_bucket_region_changes_serialized_endpoint(self):
        self.request_serializer.cache_bucket_region(
            self.bucket, 'eu-central-1'
        )
        with self.request_serializer.bucket_region(self.bucket) as region:
            self.assertEqual(region, 'eu-central-1')
            crt_request = self._serialize_get_object()
        self.assertEqual(
            crt_request.headers.get('host'), 's3.eu-central-1.amazonaws.com'
        )

    def test_bucket_region_yields_none_for_configured_region(self):
        self.request_serializer.cache_bucket_region(self.bucket, self.region)
        with self.request_serializer.bucket_region(self.bucket) as region:
            self.assertIsNone(region)

    def test_cached_region_not_used_outside_bucket_region(self):
        self.request_serializer.cache_bucket_region(
            self.bucket, 'eu-central-1'
        )
        crt_request = self._serialize_get_object()
        self.assertEqual(crt_request.headers.get('host'), self.expected_host)

    def test_bucket_region_keeps_region_it_yielded(self):
        # A region cached while a request is built must not change it, or
        # its URL and signature end up in different regions.
        with self.request_serializer.bucket_region(self.bucket) as region:
            self.request_serializer.cache_bucket_region(
                self.bucket, 'eu-central-1'
            )
            crt_request = self._serialize_get_object()
        self.assertIsNone(region)
        self.assertEqual(crt_request.headers.get('host'), self.expected_host)

    def test_get_configured_region(self):
        self.assertEqual(
            self.request_serializer.get_configured_region(), self.region
        )

    def test_is_redirect_error(self):
        wrong_signing_region = (
            b'<Error><Code>AuthorizationHeaderMalformed</Code>'
            b'<Region>eu-central-1</Region></Error>'
        )
        cases = [
            ('permanent redirect', True, {'operation_name': 'PutObject'}),
            (
                'head object 301 with no body',
                True,
                {
                    'body': b'',
                    'operation_name': 'HeadObject',
                    'region': 'eu-central-1',
                },
            ),
            (
                'wrong signing region',
                True,
                {
                    'status_code': 400,
                    'body': wrong_signing_region,
                    'operation_name': 'PutObject',
                },
            ),
            (
                'access denied',
                False,
                {
                    'status_code': 403,
                    'body': b'<Error><Code>AccessDenied</Code></Error>',
                    'operation_name': 'PutObject',
                },
            ),
        ]
        for name, expected, error_kwargs in cases:
            with self.subTest(name):
                error = self._create_redirect_error(**error_kwargs)
                self.assertIs(
                    self.request_serializer.is_redirect_error(
                        'put_object', error
                    ),
                    expected,
                )
        with self.subTest('not an S3 response error'):
            self.assertFalse(
                self.request_serializer.is_redirect_error(
                    'put_object', awscrt.exceptions.from_code(0)
                )
            )

    def test_get_bucket_region_from_header(self):
        error = self._create_redirect_error(body=None, region='eu-central-1')
        self.assertEqual(
            self.request_serializer.get_bucket_region(
                self.bucket, 'get_object', error
            ),
            'eu-central-1',
        )

    def test_get_bucket_region_from_error_body(self):
        body = (
            b'<Error><Code>AuthorizationHeaderMalformed</Code>'
            b'<Region>eu-central-1</Region></Error>'
        )
        error = self._create_redirect_error(
            status_code=400, body=body, operation_name='PutObject'
        )
        self.assertEqual(
            self.request_serializer.get_bucket_region(
                self.bucket, 'put_object', error
            ),
            'eu-central-1',
        )

    def test_get_bucket_region_is_none_when_error_has_no_region(self):
        error = self._create_redirect_error(operation_name='PutObject')
        self.assertIsNone(
            self.request_serializer.get_bucket_region(
                self.bucket, 'put_object', error
            )
        )

    def test_serialize_head_bucket_request(self):
        crt_request = self.request_serializer.serialize_head_bucket_request(
            self.bucket
        )
        self.assertEqual(crt_request.method, 'HEAD')
        self.assertEqual(crt_request.headers.get('host'), self.expected_host)
        self.assertEqual(crt_request.path, f'/{self.bucket}')
        # The CRT client signs it.
        self.assertIsNone(crt_request.headers.get('Authorization'))

    def test_get_bucket_region_rejects_invalid_region(self):
        error = self._create_redirect_error(region='invalid region!')
        with self.assertRaises(InvalidRegionError):
            self.request_serializer.get_bucket_region(
                self.bucket, 'get_object', error
            )

    def test_get_bucket_region_ignores_arn_bucket(self):
        error = self._create_redirect_error(region='eu-central-1')
        bucket = 'arn:aws:s3:us-west-2:123456789012:accesspoint/myendpoint'
        self.assertIsNone(
            self.request_serializer.get_bucket_region(
                bucket, 'get_object', error
            )
        )

    def test_get_bucket_region_ignores_non_redirect(self):
        error = self._create_redirect_error(
            status_code=403,
            body=b'<Error><Code>AccessDenied</Code></Error>',
            region='eu-central-1',
        )
        self.assertIsNone(
            self.request_serializer.get_bucket_region(
                self.bucket, 'get_object', error
            )
        )


@requires_crt_pytest
class TestBaseCRTRequestSerializer:
    def test_never_redirects(self):
        serializer = s3transfer.crt.BaseCRTRequestSerializer()
        serializer.cache_bucket_region('bucket', 'eu-central-1')
        assert serializer.get_cached_bucket_region('bucket') is None
        with serializer.bucket_region('bucket') as region:
            assert region is None
        assert not serializer.is_redirect_error('put_object', Exception())
        assert (
            serializer.get_bucket_region('bucket', 'put_object', Exception())
            is None
        )
        assert serializer.serialize_head_bucket_request('bucket') is None


@requires_crt_pytest
class TestBotocoreCRTCredentialsWrapper:
    @pytest.fixture
    def botocore_credentials(self):
        return Credentials(
            access_key='access_key', secret_key='secret_key', token='token'
        )

    def assert_crt_credentials(
        self,
        crt_credentials,
        expected_access_key='access_key',
        expected_secret_key='secret_key',
        expected_token='token',
    ):
        assert crt_credentials.access_key_id == expected_access_key
        assert crt_credentials.secret_access_key == expected_secret_key
        assert crt_credentials.session_token == expected_token

    def test_fetch_crt_credentials_successfully(self, botocore_credentials):
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            botocore_credentials
        )
        crt_credentials = wrapper()
        self.assert_crt_credentials(crt_credentials)

    def test_wrapper_does_not_cache_frozen_credentials(self):
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = [
            ReadOnlyCredentials('access_key_1', 'secret_key_1', 'token_1'),
            ReadOnlyCredentials('access_key_2', 'secret_key_2', 'token_2'),
        ]
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )

        crt_credentials_1 = wrapper()
        self.assert_crt_credentials(
            crt_credentials_1,
            expected_access_key='access_key_1',
            expected_secret_key='secret_key_1',
            expected_token='token_1',
        )

        crt_credentials_2 = wrapper()
        self.assert_crt_credentials(
            crt_credentials_2,
            expected_access_key='access_key_2',
            expected_secret_key='secret_key_2',
            expected_token='token_2',
        )

        assert mock_credentials.get_frozen_credentials.call_count == 2

    def test_raises_error_when_resolved_credentials_is_none(self):
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(None)
        with pytest.raises(NoCredentialsError):
            wrapper()

    def test_to_crt_credentials_provider(self, botocore_credentials):
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            botocore_credentials
        )
        crt_credentials_provider = wrapper.to_crt_credentials_provider()
        assert isinstance(
            crt_credentials_provider, awscrt.auth.AwsCredentialsProvider
        )
        get_credentials_future = crt_credentials_provider.get_credentials()
        crt_credentials = get_credentials_future.result()
        self.assert_crt_credentials(crt_credentials)

    def test_records_error_raised_after_sequence(self):
        error = NoCredentialsError()
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = error
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        sequence = wrapper.current_sequence()

        with pytest.raises(NoCredentialsError):
            wrapper()

        saved = wrapper.error_since(sequence)
        assert isinstance(saved, NoCredentialsError)
        assert str(saved) == str(error)

    def test_saved_error_keeps_error_details(self):
        error = ClientError(
            {'Error': {'Code': 'AccessDenied', 'Message': 'denied'}},
            'AssumeRole',
        )
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = error
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        sequence = wrapper.current_sequence()

        with pytest.raises(ClientError):
            wrapper()

        saved = wrapper.error_since(sequence)
        assert type(saved) is ClientError
        assert saved.response == error.response
        assert saved.operation_name == 'AssumeRole'

    def test_saved_error_does_not_keep_traceback(self):
        error = NoCredentialsError()
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = error
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        sequence = wrapper.current_sequence()

        with pytest.raises(NoCredentialsError) as excinfo:
            wrapper()

        # The original error is raised unchanged to the CRT.
        assert excinfo.value is error
        assert error.__traceback__ is not None
        saved = wrapper.error_since(sequence)
        assert saved is not error
        assert saved.__traceback__ is None

    def test_ignores_error_raised_before_sequence(self):
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = [
            NoCredentialsError(),
            ReadOnlyCredentials('access_key', 'secret_key', 'token'),
        ]
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        with pytest.raises(NoCredentialsError):
            wrapper()
        sequence = wrapper.current_sequence()

        wrapper()

        assert wrapper.error_since(sequence) is None

    def test_access_key_since_returns_unchanged_key(self):
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.return_value = (
            ReadOnlyCredentials('access_key', 'secret_key', 'token')
        )
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        wrapper()
        sequence = wrapper.current_sequence()

        wrapper()

        assert wrapper.access_key_since(sequence) == 'access_key'

    def test_access_key_since_returns_first_key(self):
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            Credentials('access_key', 'secret_key', 'token')
        )
        sequence = wrapper.current_sequence()

        wrapper()

        assert wrapper.access_key_since(sequence) == 'access_key'

    def test_access_key_since_is_unknown_when_key_changed(self):
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = [
            ReadOnlyCredentials('access_key_1', 'secret_key', 'token'),
            ReadOnlyCredentials('access_key_2', 'secret_key', 'token'),
        ]
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        wrapper()
        sequence = wrapper.current_sequence()

        wrapper()

        assert wrapper.access_key_since(sequence) is None

    def test_access_key_since_counts_calls_that_finish_after_sequence(self):
        # A call that started before the sequence but finishes after it,
        # with a new key, means the key changed after the sequence.
        refreshing = threading.Event()
        finish_refresh = threading.Event()

        def get_frozen_credentials():
            if threading.current_thread().name == 'refresh':
                refreshing.set()
                finish_refresh.wait()
                return ReadOnlyCredentials('new_key', 'secret_key', 'token')
            return ReadOnlyCredentials('old_key', 'secret_key', 'token')

        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.side_effect = (
            get_frozen_credentials
        )
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            mock_credentials
        )
        refresh = threading.Thread(target=wrapper, name='refresh')
        refresh.start()
        refreshing.wait()
        sequence = wrapper.current_sequence()

        wrapper()
        finish_refresh.set()
        refresh.join()

        assert wrapper.access_key_since(sequence) is None

    def test_access_key_since_is_unknown_before_any_call(self):
        wrapper = s3transfer.crt.BotocoreCRTCredentialsWrapper(
            Credentials('access_key', 'secret_key', 'token')
        )

        assert wrapper.access_key_since(wrapper.current_sequence()) is None


@requires_crt_pytest
class TestCRTTransferCoordinatorCredentials:
    @pytest.fixture
    def mock_credentials(self):
        mock_credentials = mock.Mock(Credentials)
        mock_credentials.get_frozen_credentials.return_value = (
            ReadOnlyCredentials('access_key', 'secret_key', 'token')
        )
        return mock_credentials

    @pytest.fixture
    def wrapper(self, mock_credentials):
        return s3transfer.crt.BotocoreCRTCredentialsWrapper(mock_credentials)

    def _delegate_failure(self):
        return awscrt.exceptions.AwsCrtError(
            code=6153,
            name='AWS_AUTH_CREDENTIALS_PROVIDER_DELEGATE_FAILURE',
            message='Valid credentials could not be sourced',
        )

    def _expired_token_error(self):
        return ClientError(
            {'Error': {'Code': 'ExpiredToken', 'Message': 'expired'}},
            'GetObject',
        )

    def test_raises_credentials_error_for_delegate_failure(
        self, wrapper, mock_credentials
    ):
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            credentials_wrapper=wrapper
        )
        error = NoCredentialsError()
        mock_credentials.get_frozen_credentials.side_effect = error
        with pytest.raises(NoCredentialsError):
            wrapper()
        crt_error = self._delegate_failure()

        with pytest.raises(NoCredentialsError) as excinfo:
            coordinator.handle_exception(crt_error)

        assert str(excinfo.value) == str(error)
        assert excinfo.value.__cause__ is crt_error

    def test_each_transfer_raises_its_own_credentials_error(
        self, wrapper, mock_credentials
    ):
        first = s3transfer.crt.CRTTransferCoordinator(
            credentials_wrapper=wrapper
        )
        second = s3transfer.crt.CRTTransferCoordinator(
            credentials_wrapper=wrapper
        )
        mock_credentials.get_frozen_credentials.side_effect = (
            NoCredentialsError()
        )
        sequence = wrapper.current_sequence()
        with pytest.raises(NoCredentialsError):
            wrapper()
        first_crt_error = self._delegate_failure()
        second_crt_error = self._delegate_failure()

        with pytest.raises(NoCredentialsError) as first_excinfo:
            first.handle_exception(first_crt_error)
        with pytest.raises(NoCredentialsError) as second_excinfo:
            second.handle_exception(second_crt_error)

        assert first_excinfo.value is not second_excinfo.value
        assert first_excinfo.value.__cause__ is first_crt_error
        assert second_excinfo.value.__cause__ is second_crt_error
        # Raising the copies doesn't modify the saved exception.
        saved = wrapper.error_since(sequence)
        assert saved.__traceback__ is None
        assert saved.__cause__ is None

    def test_raises_credentials_error_that_cannot_be_copied(
        self, wrapper, mock_credentials
    ):
        class UncopyableError(Exception):
            def __init__(self, message, detail):
                super().__init__(message)
                self.detail = detail

        coordinator = s3transfer.crt.CRTTransferCoordinator(
            credentials_wrapper=wrapper
        )
        error = UncopyableError('message', 'detail')
        mock_credentials.get_frozen_credentials.side_effect = error
        with pytest.raises(UncopyableError):
            wrapper()
        crt_error = self._delegate_failure()

        with pytest.raises(UncopyableError) as excinfo:
            coordinator.handle_exception(crt_error)

        assert excinfo.value is error
        assert excinfo.value.__cause__ is crt_error

    def test_ignores_credentials_error_from_before_transfer(
        self, wrapper, mock_credentials
    ):
        mock_credentials.get_frozen_credentials.side_effect = (
            NoCredentialsError()
        )
        with pytest.raises(NoCredentialsError):
            wrapper()
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            credentials_wrapper=wrapper
        )
        crt_error = self._delegate_failure()

        with pytest.raises(awscrt.exceptions.AwsCrtError) as excinfo:
            coordinator.handle_exception(crt_error)

        assert excinfo.value is crt_error

    def test_other_crt_errors_are_unchanged(self, wrapper, mock_credentials):
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            credentials_wrapper=wrapper
        )
        mock_credentials.get_frozen_credentials.side_effect = (
            NoCredentialsError()
        )
        with pytest.raises(NoCredentialsError):
            wrapper()
        crt_error = awscrt.exceptions.from_code(0)

        with pytest.raises(awscrt.exceptions.AwsCrtError) as excinfo:
            coordinator.handle_exception(crt_error)

        assert excinfo.value is crt_error

    def test_delegate_failure_unchanged_without_wrapper(self):
        coordinator = s3transfer.crt.CRTTransferCoordinator()
        crt_error = self._delegate_failure()

        with pytest.raises(awscrt.exceptions.AwsCrtError) as excinfo:
            coordinator.handle_exception(crt_error)

        assert excinfo.value is crt_error

    def test_invalidates_credentials_rejected_by_s3(
        self, wrapper, mock_credentials
    ):
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            exception_translator=lambda e: self._expired_token_error(),
            credentials_wrapper=wrapper,
        )
        wrapper()

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with pytest.raises(ClientError):
                coordinator.handle_exception(Exception())

        invalidate.assert_called_once_with(
            mock_credentials, 'ExpiredToken', None, 'access_key'
        )

    def test_passes_operation_model(self, wrapper, mock_credentials):
        service_model = mock.Mock()
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            exception_translator=lambda e: self._expired_token_error(),
            credentials_wrapper=wrapper,
            service_model=service_model,
        )
        wrapper()

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with pytest.raises(ClientError):
                coordinator.handle_exception(Exception())

        service_model.operation_model.assert_called_once_with('GetObject')
        invalidate.assert_called_once_with(
            mock_credentials,
            'ExpiredToken',
            service_model.operation_model.return_value,
            'access_key',
        )

    def test_invalidates_without_operation_name(
        self, wrapper, mock_credentials
    ):
        service_model = mock.Mock()
        error = ClientError(
            {'Error': {'Code': 'ExpiredToken', 'Message': 'expired'}}, None
        )
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            exception_translator=lambda e: error,
            credentials_wrapper=wrapper,
            service_model=service_model,
        )
        wrapper()

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with pytest.raises(ClientError):
                coordinator.handle_exception(Exception())

        service_model.operation_model.assert_not_called()
        invalidate.assert_called_once_with(
            mock_credentials, 'ExpiredToken', None, 'access_key'
        )

    def test_lookup_failure_raises_original_error(self, wrapper):
        service_model = mock.Mock()
        service_model.operation_model.side_effect = Exception('boom')
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            exception_translator=lambda e: self._expired_token_error(),
            credentials_wrapper=wrapper,
            service_model=service_model,
        )
        wrapper()

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with pytest.raises(ClientError) as excinfo:
                coordinator.handle_exception(Exception())

        assert excinfo.value.response['Error']['Code'] == 'ExpiredToken'
        invalidate.assert_not_called()

    def test_does_not_invalidate_when_not_allowed(self, wrapper):
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            exception_translator=lambda e: self._expired_token_error(),
            credentials_wrapper=wrapper,
            allow_invalidation=False,
        )
        wrapper()

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with pytest.raises(ClientError):
                coordinator.handle_exception(Exception())

        invalidate.assert_not_called()

    def test_invalidation_failure_raises_original_error(self, wrapper):
        coordinator = s3transfer.crt.CRTTransferCoordinator(
            exception_translator=lambda e: self._expired_token_error(),
            credentials_wrapper=wrapper,
        )
        wrapper()

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials',
            side_effect=Exception('boom'),
        ):
            with pytest.raises(ClientError) as excinfo:
                coordinator.handle_exception(Exception())

        assert excinfo.value.response['Error']['Code'] == 'ExpiredToken'


@requires_crt()
class TestCRTTransferFuture(unittest.TestCase):
    def setUp(self):
        self.mock_s3_request = mock.Mock(awscrt.s3.S3RequestType)
        self.mock_crt_future = mock.Mock(awscrt.s3.Future)
        self.mock_s3_request.finished_future = self.mock_crt_future
        self.coordinator = s3transfer.crt.CRTTransferCoordinator(
            completion_future=self.mock_crt_future
        )
        self.coordinator.set_s3_request(self.mock_s3_request)
        self.future = s3transfer.crt.CRTTransferFuture(
            coordinator=self.coordinator
        )

    def test_set_exception(self):
        self.future.set_exception(CustomFutureException())
        with self.assertRaises(CustomFutureException):
            self.future.result()

    def test_set_exception_raises_error_when_not_done(self):
        self.mock_crt_future.done.return_value = False
        with self.assertRaises(TransferNotDoneError):
            self.future.set_exception(CustomFutureException())

    def test_set_exception_can_override_previous_exception(self):
        self.future.set_exception(Exception())
        self.future.set_exception(CustomFutureException())
        with self.assertRaises(CustomFutureException):
            self.future.result()


@requires_crt_pytest
class TestCRTTransferCoordinator:
    def setup_method(self):
        self.completion_future = Future()
        self.coordinator = s3transfer.crt.CRTTransferCoordinator(
            completion_future=self.completion_future
        )

    def create_s3_request(self):
        s3_request = mock.Mock(awscrt.s3.S3Request)
        s3_request.finished_future = Future()
        return s3_request

    def test_original_request_cannot_replace_redirect(self):
        first_request = self.create_s3_request()
        second_request = self.create_s3_request()
        # The retry registered before the original request returned.
        self.coordinator.set_s3_request(
            second_request, is_region_redirect=True
        )
        self.coordinator.set_s3_request(first_request)
        assert self.coordinator.s3_request is second_request

    def test_cancel_cancels_redirected_request(self):
        first_request = self.create_s3_request()
        second_request = self.create_s3_request()
        self.coordinator.set_s3_request(first_request)
        self.coordinator.set_s3_request(
            second_request, is_region_redirect=True
        )
        self.coordinator.cancel()
        second_request.cancel.assert_called_once_with()
        first_request.cancel.assert_not_called()

    def test_cancel_before_request_cancels_request(self):
        self.coordinator.cancel()
        s3_request = self.create_s3_request()
        self.coordinator.set_s3_request(s3_request)
        assert self.coordinator.cancelled
        s3_request.cancel.assert_called_once_with()

    def test_complete_resolves_completion_future(self):
        self.coordinator.complete()
        assert self.coordinator.done()
        assert self.coordinator.result() is None

    def test_complete_with_error(self):
        self.coordinator.complete(CustomFutureException())
        with pytest.raises(CustomFutureException):
            self.coordinator.result()

    def test_complete_is_idempotent(self):
        self.coordinator.complete()
        self.coordinator.complete(CustomFutureException())
        assert self.coordinator.result() is None

    def test_not_done_when_native_request_fails(self):
        # The transfer may still be retried in another region.
        s3_request = self.create_s3_request()
        self.coordinator.set_s3_request(s3_request)
        s3_request.finished_future.set_exception(CustomFutureException())
        assert not self.coordinator.done()


@requires_crt_pytest
class TestCRTS3RegionRedirectPolicy:
    def setup_method(self):
        self.bucket = 'mybucket'
        self.error = Exception('wrong region')
        self.serializer = mock.Mock(
            s3transfer.crt.BotocoreCRTRequestSerializer
        )
        self.serializer.get_cached_bucket_region.return_value = None
        self.serializer.is_redirect_error.return_value = True
        self.serializer.get_bucket_region.return_value = 'eu-central-1'
        self.serializer.get_configured_region.return_value = 'us-west-2'
        self.policy = s3transfer.crt.CRTS3RegionRedirectPolicy(self.serializer)

    def is_candidate(self, **overrides):
        kwargs = {
            'bucket': self.bucket,
            'transfer_type': 'put_object',
            'error': self.error,
            'is_region_redirect': False,
            'bytes_transferred': 0,
            'cancelled': False,
            'is_replayable': True,
        }
        kwargs.update(overrides)
        return self.policy.is_error_redirect_candidate(**kwargs)

    def get_retry_region(self, request_region=None):
        return self.policy.get_retry_region(
            self.bucket, 'put_object', self.error, request_region
        )

    def test_returns_and_caches_discovered_region(self):
        assert self.get_retry_region() == 'eu-central-1'
        self.serializer.cache_bucket_region.assert_called_once_with(
            self.bucket, 'eu-central-1'
        )

    def test_falls_back_to_head_bucket_when_error_has_no_region(self):
        self.serializer.get_bucket_region.return_value = None
        head_bucket_region = mock.Mock(return_value='eu-central-1')
        policy = s3transfer.crt.CRTS3RegionRedirectPolicy(
            self.serializer, head_bucket_region=head_bucket_region
        )
        assert (
            policy.get_retry_region(self.bucket, 'put_object', self.error)
            == 'eu-central-1'
        )
        head_bucket_region.assert_called_once_with(self.bucket)

    def test_returns_none_when_head_bucket_fails(self):
        self.serializer.get_bucket_region.return_value = None
        policy = s3transfer.crt.CRTS3RegionRedirectPolicy(
            self.serializer,
            head_bucket_region=mock.Mock(side_effect=RuntimeError()),
        )
        assert (
            policy.get_retry_region(self.bucket, 'put_object', self.error)
            is None
        )
        self.serializer.cache_bucket_region.assert_not_called()

    def test_returns_none_when_region_not_found(self):
        self.serializer.get_bucket_region.return_value = None
        assert self.get_retry_region() is None
        self.serializer.cache_bucket_region.assert_not_called()

    def test_returns_none_when_lookup_raises(self):
        self.serializer.get_bucket_region.side_effect = InvalidRegionError(
            region_name='not a region!'
        )
        assert self.get_retry_region() is None
        self.serializer.cache_bucket_region.assert_not_called()

    @pytest.mark.parametrize(
        'found_region,request_region',
        [
            # The request used the configured region.
            ('us-west-2', None),
            # The request was already redirected to this region.
            ('eu-west-1', 'eu-west-1'),
        ],
    )
    def test_returns_none_for_region_that_failed(
        self, found_region, request_region
    ):
        self.serializer.get_bucket_region.return_value = found_region
        assert self.get_retry_region(request_region=request_region) is None
        self.serializer.cache_bucket_region.assert_not_called()

    def test_reuses_region_found_by_another_transfer(self):
        self.serializer.get_cached_bucket_region.return_value = 'eu-west-1'
        assert self.get_retry_region() == 'eu-west-1'
        self.serializer.get_bucket_region.assert_not_called()

    def test_looks_up_region_again_when_cached_region_failed(self):
        self.serializer.get_cached_bucket_region.return_value = 'eu-west-1'
        assert self.get_retry_region(request_region='eu-west-1') == (
            'eu-central-1'
        )

    def test_is_candidate_for_failed_replayable_transfer(self):
        assert self.is_candidate()

    @pytest.mark.parametrize(
        'overrides',
        [
            {'is_region_redirect': True},
            {'bytes_transferred': 1},
            {'cancelled': True},
            {'is_replayable': False},
            {'bucket': 'mybucket--usw2-az5--x-s3'},
            {
                'bucket': (
                    'arn:aws:s3::123456789012:accesspoint/mfzwi23gnjvgw.mrap'
                )
            },
        ],
    )
    def test_not_candidate(self, overrides):
        assert not self.is_candidate(**overrides)
        self.serializer.is_redirect_error.assert_not_called()

    def test_not_candidate_when_error_is_not_redirect(self):
        self.serializer.is_redirect_error.return_value = False
        assert not self.is_candidate()

    def test_candidate_check_does_not_look_up_region(self):
        self.is_candidate()
        self.serializer.get_bucket_region.assert_not_called()


@requires_crt_pytest
class TestCreateRegionSigningConfig:
    def test_signs_for_region_with_client_credentials(self):
        signing_config = s3transfer.crt._create_region_signing_config(
            'eu-central-1'
        )
        assert signing_config.region == 'eu-central-1'
        assert signing_config.algorithm == awscrt.auth.AwsSigningAlgorithm.V4
        # botocore already encoded the URI for S3.
        assert signing_config.use_double_uri_encode is False
        assert signing_config.should_normalize_uri_path is False


@requires_crt()
class TestOnBodyFileObjWriter(unittest.TestCase):
    def test_call(self):
        fileobj = io.BytesIO()
        writer = s3transfer.crt.OnBodyFileObjWriter(fileobj)
        writer(chunk=b'content')
        self.assertEqual(fileobj.getvalue(), b'content')


@requires_crt_pytest
class TestCreateS3CRTClient:
    @pytest.mark.parametrize(
        'provided_bytes_per_sec,recommended_gbps,expected_gbps',
        [
            (None, 100.0, 100.0),
            (None, None, 10.0),
            # NOTE: create_s3_crt_client() accepts target throughput as bytes
            # per second and it is converted to gigabits per second for the
            # CRT client instantiation.
            (1_000_000_000, None, 8.0),
            (1_000_000_000, 100.0, 8.0),
        ],
    )
    def test_target_throughput(
        self,
        provided_bytes_per_sec,
        recommended_gbps,
        expected_gbps,
        mock_s3_crt_client,
        mock_get_recommended_throughput_target_gbps,
    ):
        mock_get_recommended_throughput_target_gbps.return_value = (
            recommended_gbps
        )
        s3transfer.crt.create_s3_crt_client(
            'us-west-2',
            target_throughput=provided_bytes_per_sec,
        )
        assert (
            mock_s3_crt_client.call_args[1]['throughput_target_gbps']
            == expected_gbps
        )

    def test_always_enables_s3express(self, mock_s3_crt_client):
        s3transfer.crt.create_s3_crt_client('us-west-2')
        assert mock_s3_crt_client.call_args[1]['enable_s3express'] is True

    def test_empty_verify_value_raises(self, mock_s3_crt_client):
        with pytest.raises(InvalidConfigError):
            s3transfer.crt.create_s3_crt_client('us-west-2', verify='')

    def test_whitespace_verify_value_raises(self, mock_s3_crt_client):
        with pytest.raises(InvalidConfigError):
            s3transfer.crt.create_s3_crt_client('us-west-2', verify='   ')

    def test_verify_false_disables_verification(self, mock_s3_crt_client):
        with (
            mock.patch('s3transfer.crt.TlsContextOptions') as mock_tls_options,
            mock.patch('s3transfer.crt.ClientTlsContext'),
        ):
            s3transfer.crt.create_s3_crt_client('us-west-2', verify=False)
        assert mock_tls_options.return_value.verify_peer is False
