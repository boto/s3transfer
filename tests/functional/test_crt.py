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
import fnmatch
import io
import os
import threading
import time
from concurrent.futures import Future

from botocore.credentials import CredentialResolver, ReadOnlyCredentials
from botocore.exceptions import ClientError, NoCredentialsError
from botocore.session import Session

from s3transfer.constants import MB
from s3transfer.manager import TransferConfig
from s3transfer.subscribers import BaseSubscriber
from tests import (
    HAS_CRT,
    FileCreator,
    NonSeekableReader,
    NonSeekableWriter,
    mock,
    requires_crt,
    unittest,
)

if HAS_CRT:
    import awscrt

    import s3transfer.crt


class submitThread(threading.Thread):
    def __init__(self, transfer_manager, futures, callargs):
        threading.Thread.__init__(self)
        self._transfer_manager = transfer_manager
        self._futures = futures
        self._callargs = callargs

    def run(self):
        self._futures.append(self._transfer_manager.download(*self._callargs))


class RecordingSubscriber(BaseSubscriber):
    def __init__(self):
        self.on_queued_called = False
        self.on_done_called = False
        self.bytes_transferred = 0
        self.on_queued_future = None
        self.on_done_future = None

    def on_queued(self, future, **kwargs):
        self.on_queued_called = True
        self.on_queued_future = future

    def on_done(self, future, **kwargs):
        self.on_done_called = True
        self.on_done_future = future


@requires_crt()
class TestCRTTransferManager(unittest.TestCase):
    def setUp(self):
        self.region = 'us-west-2'
        self.bucket = "test_bucket"
        self.s3express_bucket = 's3expressbucket--usw2-az5--x-s3'
        self.mrap_accesspoint = (
            'arn:aws:s3::123456789012:accesspoint/mfzwi23gnjvgw.mrap'
        )
        self.mrap_bucket = 'mfzwi23gnjvgw.mrap'
        self.key = "test_key"
        self.expected_content = b'my content'
        self.expected_download_content = b'new content'
        self.files = FileCreator()
        self.filename = self.files.create_file(
            'myfile', self.expected_content, mode='wb'
        )
        self.expected_path = "/" + self.bucket + "/" + self.key
        self.expected_host = f"s3.{self.region}.amazonaws.com"
        self.expected_s3express_host = f'{self.s3express_bucket}.s3express-usw2-az5.us-west-2.amazonaws.com'
        self.expected_s3express_path = f'/{self.key}'
        self.expected_mrap_host = (
            f'{self.mrap_bucket}.accesspoint.s3-global.amazonaws.com'
        )
        self.expected_mrap_path = f"/{self.key}"
        self.s3_request = mock.Mock(awscrt.s3.S3Request)
        self.s3_crt_client = mock.Mock(awscrt.s3.S3Client)
        self.s3_crt_client.make_request.side_effect = (
            self._simulate_make_request_side_effect
        )
        self.session = Session()
        self.session.set_config_variable('region', self.region)
        self.request_serializer = s3transfer.crt.BotocoreCRTRequestSerializer(
            self.session
        )
        self.transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
        )
        self.record_subscriber = RecordingSubscriber()
        self.response_status_code = 200
        self.response_headers = []

    def tearDown(self):
        self.files.remove_all()

    def _assert_expected_crt_http_request(
        self,
        crt_http_request,
        expected_http_method='GET',
        expected_host=None,
        expected_path=None,
        expected_body_content=None,
        expected_content_length=None,
        expected_missing_headers=None,
        expected_extra_headers=None,
    ):
        if expected_host is None:
            expected_host = self.expected_host
        if expected_path is None:
            expected_path = self.expected_path
        self.assertEqual(crt_http_request.method, expected_http_method)
        self.assertEqual(crt_http_request.headers.get("host"), expected_host)
        self.assertEqual(crt_http_request.path, expected_path)
        if expected_body_content is not None:
            # Note: The underlying CRT awscrt.io.InputStream does not expose
            # a public read method so we have to reach into the private,
            # underlying stream to determine the content. We should update
            # to use a public interface if a public interface is ever exposed.
            self.assertEqual(
                crt_http_request.body_stream._stream.read(),
                expected_body_content,
            )
        if expected_content_length is not None:
            self.assertEqual(
                crt_http_request.headers.get('Content-Length'),
                str(expected_content_length),
            )
        header_names = [
            header[0].lower() for header in crt_http_request.headers
        ]
        if expected_missing_headers is not None:
            for expected_missing_header in expected_missing_headers:
                self.assertNotIn(expected_missing_header.lower(), header_names)
        if expected_extra_headers is not None:
            for header, value in expected_extra_headers.items():
                self.assertEqual(crt_http_request.headers.get(header), value)

    def _assert_expected_s3express_request(
        self, make_request_kwargs, expected_http_method='GET'
    ):
        self._assert_expected_crt_http_request(
            make_request_kwargs["request"],
            expected_host=self.expected_s3express_host,
            expected_path=self.expected_s3express_path,
            expected_http_method=expected_http_method,
        )
        self.assertIn('signing_config', make_request_kwargs)
        self.assertEqual(
            make_request_kwargs['signing_config'].algorithm,
            awscrt.auth.AwsSigningAlgorithm.V4_S3EXPRESS,
        )
        self.assertFalse(
            make_request_kwargs['signing_config'].use_double_uri_encode,
        )
        self.assertFalse(
            make_request_kwargs['signing_config'].should_normalize_uri_path,
        )

    def _assert_expected_mrap_request(
        self, make_request_kwargs, expected_http_method='GET'
    ):
        self._assert_expected_crt_http_request(
            make_request_kwargs["request"],
            expected_host=self.expected_mrap_host,
            expected_path=self.expected_mrap_path,
            expected_http_method=expected_http_method,
        )
        self.assertIn('signing_config', make_request_kwargs)
        self.assertEqual(
            make_request_kwargs['signing_config'].algorithm,
            awscrt.auth.AwsSigningAlgorithm.V4_ASYMMETRIC,
        )
        self.assertEqual(make_request_kwargs['signing_config'].region, "*")
        self.assertFalse(
            make_request_kwargs['signing_config'].use_double_uri_encode,
        )
        self.assertFalse(
            make_request_kwargs['signing_config'].should_normalize_uri_path,
        )

    def _assert_subscribers_called(self, expected_future=None):
        self.assertTrue(self.record_subscriber.on_queued_called)
        self.assertTrue(self.record_subscriber.on_done_called)
        if expected_future:
            self.assertIs(
                self.record_subscriber.on_queued_future, expected_future
            )
            self.assertIs(
                self.record_subscriber.on_done_future, expected_future
            )

    def _get_expected_upload_checksum_config(self, **overrides):
        checksum_config_kwargs = {
            'algorithm': awscrt.s3.S3ChecksumAlgorithm.CRC32,
            'location': awscrt.s3.S3ChecksumLocation.TRAILER,
        }
        checksum_config_kwargs.update(overrides)
        return awscrt.s3.S3ChecksumConfig(**checksum_config_kwargs)

    def _get_expected_download_checksum_config(self, **overrides):
        checksum_config_kwargs = {
            'validate_response': True,
        }
        checksum_config_kwargs.update(overrides)
        return awscrt.s3.S3ChecksumConfig(**checksum_config_kwargs)

    def _invoke_done_callbacks(self, **kwargs):
        callargs = self.s3_crt_client.make_request.call_args
        callargs_kwargs = callargs[1]
        on_done = callargs_kwargs["on_done"]
        on_done(error=kwargs.get('error'))

    def _simulate_file_download(self, recv_filepath):
        self.files.create_file(
            recv_filepath, self.expected_download_content, mode='wb'
        )

    def _simulate_on_body_download(self, on_body_callback):
        on_body_callback(chunk=self.expected_download_content, offset=0)

    def _simulate_make_request_side_effect(self, **kwargs):
        if kwargs.get('on_headers'):
            kwargs['on_headers'](
                status_code=self.response_status_code,
                headers=self.response_headers,
            )
        if kwargs.get('recv_filepath'):
            self._simulate_file_download(kwargs['recv_filepath'])
        if kwargs.get('on_body'):
            self._simulate_on_body_download(kwargs['on_body'])
        self._invoke_done_callbacks()
        return self.s3_request

    def test_upload(self):
        future = self.transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, [self.record_subscriber]
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.PUT_OBJECT,
                'on_headers': mock.ANY,
                'send_filepath': self.filename,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'checksum_config': self._get_expected_upload_checksum_config(),
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='PUT',
            expected_content_length=len(self.expected_content),
            expected_missing_headers=['Content-MD5'],
        )
        self._assert_subscribers_called(future)

    def test_upload_records_response(self):
        self.response_headers = [
            ('ETag', '"myetag-3"'),
            ('x-amz-version-id', 'myversion'),
            (
                'x-amz-expiration',
                'expiry-date="Fri, 30 Oct 2026 00:00:00 GMT", rule-id="rule"',
            ),
            ('x-amz-request-id', 'myrequestid'),
        ]
        future = self.transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, [self.record_subscriber]
        )
        future.result()

        self.assertEqual(
            future.meta.response,
            {
                'ETag': '"myetag-3"',
                'VersionId': 'myversion',
                'Expiration': 'expiry-date="Fri, 30 Oct 2026 00:00:00 GMT", rule-id="rule"',
            },
        )

    def test_upload_from_seekable_stream(self):
        with open(self.filename, 'rb') as f:
            future = self.transfer_manager.upload(
                f, self.bucket, self.key, {}, [self.record_subscriber]
            )
            future.result()

            callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
            self.assertEqual(
                callargs_kwargs,
                {
                    'request': mock.ANY,
                    'type': awscrt.s3.S3RequestType.PUT_OBJECT,
                    'on_headers': mock.ANY,
                    'send_filepath': None,
                    'on_progress': mock.ANY,
                    'on_done': mock.ANY,
                    'checksum_config': self._get_expected_upload_checksum_config(),
                },
            )
            self._assert_expected_crt_http_request(
                callargs_kwargs["request"],
                expected_http_method='PUT',
                expected_body_content=self.expected_content,
                expected_content_length=len(self.expected_content),
                expected_missing_headers=['Content-MD5'],
            )
            self._assert_subscribers_called(future)

    def test_upload_from_nonseekable_stream(self):
        nonseekable_stream = NonSeekableReader(self.expected_content)
        future = self.transfer_manager.upload(
            nonseekable_stream,
            self.bucket,
            self.key,
            {},
            [self.record_subscriber],
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.PUT_OBJECT,
                'on_headers': mock.ANY,
                'send_filepath': None,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'checksum_config': self._get_expected_upload_checksum_config(),
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='PUT',
            expected_body_content=self.expected_content,
            expected_missing_headers=[
                'Content-MD5',
                'Content-Length',
                'Transfer-Encoding',
            ],
        )
        self._assert_subscribers_called(future)

    def test_upload_override_checksum_algorithm(self):
        future = self.transfer_manager.upload(
            self.filename,
            self.bucket,
            self.key,
            {'ChecksumAlgorithm': 'CRC32C'},
            [self.record_subscriber],
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.PUT_OBJECT,
                'on_headers': mock.ANY,
                'send_filepath': self.filename,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'checksum_config': self._get_expected_upload_checksum_config(
                    algorithm=awscrt.s3.S3ChecksumAlgorithm.CRC32C
                ),
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='PUT',
            expected_content_length=len(self.expected_content),
            expected_missing_headers=[
                'Content-MD5',
                'x-amz-sdk-checksum-algorithm',
                'X-Amz-Trailer',
            ],
        )
        self._assert_subscribers_called(future)

    def test_upload_override_checksum_algorithm_accepts_lowercase(self):
        future = self.transfer_manager.upload(
            self.filename,
            self.bucket,
            self.key,
            {'ChecksumAlgorithm': 'crc32c'},
            [self.record_subscriber],
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.PUT_OBJECT,
                'on_headers': mock.ANY,
                'send_filepath': self.filename,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'checksum_config': self._get_expected_upload_checksum_config(
                    algorithm=awscrt.s3.S3ChecksumAlgorithm.CRC32C
                ),
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='PUT',
            expected_content_length=len(self.expected_content),
            expected_missing_headers=[
                'Content-MD5',
                'x-amz-sdk-checksum-algorithm',
                'X-Amz-Trailer',
            ],
        )
        self._assert_subscribers_called(future)

    def test_upload_throws_error_for_unsupported_checksum(self):
        with self.assertRaisesRegex(
            ValueError, 'ChecksumAlgorithm: UNSUPPORTED not supported'
        ):
            self.transfer_manager.upload(
                self.filename,
                self.bucket,
                self.key,
                {'ChecksumAlgorithm': 'UNSUPPORTED'},
                [self.record_subscriber],
            )

    def test_upload_throws_error_for_unsupported_arg(self):
        with self.assertRaisesRegex(
            ValueError, "Invalid extra_args key 'ContentMD5'"
        ):
            self.transfer_manager.upload(
                self.filename,
                self.bucket,
                self.key,
                {'ContentMD5': '938c2cc0dcc05f2b68c4287040cfcf71'},
                [self.record_subscriber],
            )

    def test_upload_throws_error_on_s3_object_lambda_resource(self):
        s3_object_lambda_arn = (
            'arn:aws:s3-object-lambda:us-west-2:123456789012:'
            'accesspoint:my-accesspoint'
        )
        with self.assertRaisesRegex(ValueError, 'methods do not support'):
            self.transfer_manager.upload(
                self.filename, s3_object_lambda_arn, self.key
            )

    def test_upload_with_s3express(self):
        future = self.transfer_manager.upload(
            self.filename,
            self.s3express_bucket,
            self.key,
            {},
            [self.record_subscriber],
        )
        future.result()
        self._assert_expected_s3express_request(
            self.s3_crt_client.make_request.call_args[1],
            expected_http_method='PUT',
        )

    def test_upload_with_mrap(self):
        future = self.transfer_manager.upload(
            self.filename,
            self.mrap_accesspoint,
            self.key,
            {},
            [self.record_subscriber],
        )
        future.result()
        self._assert_expected_mrap_request(
            self.s3_crt_client.make_request.call_args[1],
            expected_http_method='PUT',
        )

    def test_upload_with_full_checksum(self):
        future = self.transfer_manager.upload(
            self.filename,
            self.bucket,
            self.key,
            {"ChecksumCRC32": "abc123"},
            [self.record_subscriber],
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.PUT_OBJECT,
                'on_headers': mock.ANY,
                'send_filepath': self.filename,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'checksum_config': None,
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='PUT',
            expected_content_length=len(self.expected_content),
            expected_missing_headers=['Content-MD5'],
            expected_extra_headers={"x-amz-checksum-crc32": "abc123"},
        )
        self._assert_subscribers_called(future)

    def test_download(self):
        future = self.transfer_manager.download(
            self.bucket, self.key, self.filename, {}, [self.record_subscriber]
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.GET_OBJECT,
                'on_headers': mock.ANY,
                'recv_filepath': mock.ANY,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'on_body': None,
                'checksum_config': self._get_expected_download_checksum_config(),
            },
        )
        # the recv_filepath will be set to a temporary file path with some
        # random suffix
        self.assertTrue(
            fnmatch.fnmatch(
                callargs_kwargs["recv_filepath"],
                f'{self.filename}.*',
            )
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='GET',
            expected_content_length=0,
        )
        self._assert_subscribers_called(future)
        with open(self.filename, 'rb') as f:
            # Check the fake response overwrites the file because of download
            self.assertEqual(f.read(), self.expected_download_content)

    def test_download_records_response(self):
        self.response_headers = [
            ('ETag', '"myetag"'),
            ('Content-Length', '11'),
            ('x-amz-meta-foo', 'bar'),
            ('x-amz-tagging-count', '2'),
            (
                'x-amz-expiration',
                'expiry-date="Fri, 30 Oct 2026 00:00:00 GMT", rule-id="rule"',
            ),
        ]
        future = self.transfer_manager.download(
            self.bucket, self.key, self.filename, {}, [self.record_subscriber]
        )
        future.result()

        self.assertEqual(
            future.meta.response,
            {
                'ETag': '"myetag"',
                'ContentLength': 11,
                'Metadata': {'foo': 'bar'},
                'TagCount': 2,
                'Expiration': 'expiry-date="Fri, 30 Oct 2026 00:00:00 GMT", rule-id="rule"',
            },
        )

    def test_download_records_response_with_invalid_expires(self):
        self.response_headers = [('ETag', '"myetag"'), ('Expires', 'never')]
        future = self.transfer_manager.download(
            self.bucket, self.key, self.filename, {}, [self.record_subscriber]
        )
        future.result()

        self.assertEqual(
            future.meta.response,
            {'ETag': '"myetag"', 'ExpiresString': 'never', 'Metadata': {}},
        )

    def test_download_succeeds_when_response_headers_are_invalid(self):
        self.response_headers = [('Content-Length', 'invalid')]
        future = self.transfer_manager.download(
            self.bucket, self.key, self.filename, {}, [self.record_subscriber]
        )
        future.result()

        self.assertIsNone(future.meta.response)

    def test_download_does_not_record_error_response_headers(self):
        self.response_status_code = 404
        self.response_headers = [('x-amz-request-id', 'myrequestid')]
        future = self.transfer_manager.download(
            self.bucket, self.key, self.filename, {}, [self.record_subscriber]
        )
        future.result()

        self.assertIsNone(future.meta.response)

    def test_download_response_is_none_when_download_fails(self):
        error = awscrt.exceptions.AwsCrtError(
            code=0, name='AWS_ERROR_S3_RESPONSE_CHECKSUM_MISMATCH', message=''
        )
        self.response_headers = [('ETag', '"myetag"')]
        self.s3_request.finished_future.result.side_effect = error

        def make_request(**kwargs):
            kwargs['on_headers'](
                status_code=200, headers=self.response_headers
            )
            kwargs['on_done'](error=error)
            return self.s3_request

        self.s3_crt_client.make_request.side_effect = make_request
        seen_by_subscriber = []

        class ResponseSubscriber(BaseSubscriber):
            def on_done(self, future, **kwargs):
                seen_by_subscriber.append(future.meta.response)

        future = self.transfer_manager.download(
            self.bucket,
            self.key,
            self.filename,
            {},
            [ResponseSubscriber()],
        )
        with self.assertRaises(awscrt.exceptions.AwsCrtError):
            future.result()

        # Subscribers must not see the metadata of a failed transfer.
        self.assertEqual(seen_by_subscriber, [None])
        self.assertIsNone(future.meta.response)

    def test_download_response_is_none_when_rename_fails(self):
        self.response_headers = [('ETag', '"myetag"')]
        self.transfer_manager._osutil.rename_file = mock.Mock(
            side_effect=OSError('rename failed')
        )
        seen_by_subscriber = []

        class ResponseSubscriber(BaseSubscriber):
            def on_done(self, future, **kwargs):
                seen_by_subscriber.append(future.meta.response)

        future = self.transfer_manager.download(
            self.bucket, self.key, self.filename, {}, [ResponseSubscriber()]
        )
        with self.assertRaises(OSError):
            future.result()

        self.assertEqual(seen_by_subscriber, [None])
        self.assertIsNone(future.meta.response)

    def test_download_to_seekable_stream(self):
        with open(self.filename, 'wb') as f:
            future = self.transfer_manager.download(
                self.bucket, self.key, f, {}, [self.record_subscriber]
            )
            future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.GET_OBJECT,
                'on_headers': mock.ANY,
                'recv_filepath': None,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'on_body': mock.ANY,
                'checksum_config': self._get_expected_download_checksum_config(),
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='GET',
            expected_content_length=0,
        )
        self._assert_subscribers_called(future)
        with open(self.filename, 'rb') as f:
            # Check the fake response overwrites the file because of download
            self.assertEqual(f.read(), self.expected_download_content)

    def test_download_to_nonseekable_stream(self):
        underlying_stream = io.BytesIO()
        nonseekable_stream = NonSeekableWriter(underlying_stream)
        future = self.transfer_manager.download(
            self.bucket,
            self.key,
            nonseekable_stream,
            {},
            [self.record_subscriber],
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.GET_OBJECT,
                'on_headers': mock.ANY,
                'recv_filepath': None,
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
                'on_body': mock.ANY,
                'checksum_config': self._get_expected_download_checksum_config(),
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='GET',
            expected_content_length=0,
        )
        self._assert_subscribers_called(future)
        self.assertEqual(
            underlying_stream.getvalue(), self.expected_download_content
        )

    def test_download_throws_error_for_unsupported_arg(self):
        with self.assertRaisesRegex(
            ValueError, "Invalid extra_args key 'Range'"
        ):
            self.transfer_manager.download(
                self.bucket,
                self.key,
                self.filename,
                {'Range': 'bytes:0-1023'},
                [self.record_subscriber],
            )

    def test_download_with_s3express(self):
        future = self.transfer_manager.download(
            self.s3express_bucket,
            self.key,
            self.filename,
            {},
            [self.record_subscriber],
        )
        future.result()
        self._assert_expected_s3express_request(
            self.s3_crt_client.make_request.call_args[1],
            expected_http_method='GET',
        )

    def test_download_with_mrap(self):
        future = self.transfer_manager.download(
            self.mrap_accesspoint,
            self.key,
            self.filename,
            {},
            [self.record_subscriber],
        )
        future.result()
        self._assert_expected_mrap_request(
            self.s3_crt_client.make_request.call_args[1],
            expected_http_method='GET',
        )

    def test_delete(self):
        future = self.transfer_manager.delete(
            self.bucket, self.key, {}, [self.record_subscriber]
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        self.assertEqual(
            callargs_kwargs,
            {
                'request': mock.ANY,
                'type': awscrt.s3.S3RequestType.DEFAULT,
                'operation_name': "DeleteObject",
                'on_progress': mock.ANY,
                'on_done': mock.ANY,
            },
        )
        self._assert_expected_crt_http_request(
            callargs_kwargs["request"],
            expected_http_method='DELETE',
            expected_content_length=0,
        )
        self._assert_subscribers_called(future)

    def test_delete_does_not_record_response(self):
        self.response_headers = [('x-amz-version-id', 'myversion')]
        future = self.transfer_manager.delete(
            self.bucket, self.key, {}, [self.record_subscriber]
        )
        future.result()

        self.assertIsNone(future.meta.response)

    def test_delete_throws_error_for_unsupported_arg(self):
        with self.assertRaisesRegex(
            ValueError, "Invalid extra_args key 'BypassGovernanceRetention'"
        ):
            self.transfer_manager.delete(
                self.bucket,
                self.key,
                {'BypassGovernanceRetention': True},
                [self.record_subscriber],
            )

    def test_delete_with_s3express(self):
        future = self.transfer_manager.delete(
            self.s3express_bucket, self.key, {}, [self.record_subscriber]
        )
        future.result()
        self._assert_expected_s3express_request(
            self.s3_crt_client.make_request.call_args[1],
            expected_http_method='DELETE',
        )

    def test_blocks_when_max_requests_processes_reached(self):
        self.s3_crt_client.make_request.return_value = self.s3_request
        # We simulate blocking by not invoking the on_done callbacks for
        # all of the requests we send. The default side effect invokes all
        # callbacks so we need to unset the side effect to avoid on_done from
        # being called in the child threads.
        self.s3_crt_client.make_request.side_effect = None
        futures = []
        callargs = (self.bucket, self.key, self.filename, {}, [])
        max_request_processes = 128  # the hard coded max processes
        all_concurrent = max_request_processes + 1
        threads = []
        for i in range(0, all_concurrent):
            thread = submitThread(self.transfer_manager, futures, callargs)
            thread.start()
            threads.append(thread)
        # Sleep until the expected max requests has been reached
        while len(futures) < max_request_processes:
            time.sleep(0.05)
        self.assertLessEqual(
            self.s3_crt_client.make_request.call_count, max_request_processes
        )
        # Release lock
        callargs = self.s3_crt_client.make_request.call_args
        callargs_kwargs = callargs[1]
        on_done = callargs_kwargs["on_done"]
        on_done(error=None)
        for thread in threads:
            thread.join()
        self.assertEqual(
            self.s3_crt_client.make_request.call_count, all_concurrent
        )

    def _cancel_function(self):
        self.cancel_called = True
        error = awscrt.exceptions.from_code(0)
        self.s3_request.finished_future.set_exception(error)
        self._invoke_done_callbacks(error=error)

    def _create_credentials_wrapper(self, side_effect=None):
        credentials = mock.Mock()
        credentials.get_frozen_credentials.return_value = ReadOnlyCredentials(
            'access_key', 'secret_key', 'token'
        )
        if side_effect is not None:
            credentials.get_frozen_credentials.side_effect = side_effect
        return credentials, s3transfer.crt.BotocoreCRTCredentialsWrapper(
            credentials
        )

    def _create_manager_with_wrapper(self, wrapper):
        return s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
            crt_credentials_wrapper=wrapper,
        )

    def _fail_transfer(self, wrapper, crt_error):
        # The CRT gets credentials from the wrapper, then fails the request.
        def make_request(**kwargs):
            try:
                wrapper()
            except Exception:
                pass
            kwargs['on_done'](error=crt_error)
            return self.s3_request

        self.s3_crt_client.make_request.side_effect = make_request

    def _expired_token_response_error(self, operation_name='GetObject'):
        return awscrt.s3.S3ResponseError(
            code=14343,
            name='AWS_ERROR_S3_INVALID_RESPONSE_STATUS',
            message='Invalid response status from request',
            status_code=400,
            headers=[('Content-Type', 'application/xml')],
            body=(
                b'<?xml version="1.0" encoding="UTF-8"?><Error>'
                b'<Code>ExpiredToken</Code>'
                b'<Message>The provided token has expired.</Message>'
                b'</Error>'
            ),
            operation_name=operation_name,
        )

    def test_credentials_error_raised_instead_of_delegate_failure(self):
        error = NoCredentialsError()
        _, wrapper = self._create_credentials_wrapper(side_effect=error)
        transfer_manager = self._create_manager_with_wrapper(wrapper)
        crt_error = awscrt.exceptions.AwsCrtError(
            code=6153,
            name='AWS_AUTH_CREDENTIALS_PROVIDER_DELEGATE_FAILURE',
            message='Valid credentials could not be sourced',
        )
        self._fail_transfer(wrapper, crt_error)

        future = transfer_manager.download(
            self.bucket, self.key, io.BytesIO(), {}, []
        )

        with self.assertRaises(NoCredentialsError) as context:
            future.result()
        self.assertEqual(str(context.exception), str(error))
        self.assertIs(context.exception.__cause__, crt_error)

    def test_credentials_rejected_by_s3_are_invalidated(self):
        credentials, wrapper = self._create_credentials_wrapper()
        transfer_manager = self._create_manager_with_wrapper(wrapper)
        self._fail_transfer(wrapper, self._expired_token_response_error())

        future = transfer_manager.download(
            self.bucket, self.key, io.BytesIO(), {}, []
        )

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with self.assertRaises(ClientError):
                future.result()
        invalidate.assert_called_once_with(
            credentials, 'ExpiredToken', mock.ANY, 'access_key'
        )
        operation_model = invalidate.call_args[0][2]
        self.assertEqual(operation_model.name, 'GetObject')

    def test_s3express_rejection_does_not_invalidate(self):
        _, wrapper = self._create_credentials_wrapper()
        transfer_manager = self._create_manager_with_wrapper(wrapper)
        self._fail_transfer(wrapper, self._expired_token_response_error())

        future = transfer_manager.download(
            self.s3express_bucket, self.key, io.BytesIO(), {}, []
        )

        with mock.patch(
            's3transfer.crt.invalidate_rejected_credentials'
        ) as invalidate:
            with self.assertRaises(ClientError):
                future.result()
        invalidate.assert_not_called()

    def test_cancel(self):
        self.s3_request.finished_future = Future()
        # Leave the request in flight so there is something to cancel.
        self.s3_crt_client.make_request.side_effect = None
        self.s3_crt_client.make_request.return_value = self.s3_request
        self.cancel_called = False
        self.s3_request.cancel = self._cancel_function
        try:
            with self.transfer_manager:
                future = self.transfer_manager.upload(
                    self.filename, self.bucket, self.key, {}, []
                )
                raise KeyboardInterrupt()
        except KeyboardInterrupt:
            pass

        with self.assertRaises(awscrt.exceptions.AwsCrtError):
            future.result()
        self.assertTrue(self.cancel_called)

    def test_serializer_error_handling(self):
        class SerializationException(Exception):
            pass

        class ExceptionRaisingSerializer(
            s3transfer.crt.BaseCRTRequestSerializer
        ):
            def serialize_http_request(self, transfer_type, future):
                raise SerializationException()

        not_impl_serializer = ExceptionRaisingSerializer()
        transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=not_impl_serializer,
        )
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )

        with self.assertRaises(SerializationException):
            future.result()

    def test_crt_s3_client_error_handling(self):
        self.s3_crt_client.make_request.side_effect = (
            awscrt.exceptions.from_code(0)
        )
        future = self.transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )
        with self.assertRaises(awscrt.exceptions.AwsCrtError):
            future.result()

    def test_transfer_config_used_in_upload_request(self):
        config = TransferConfig(
            multipart_threshold=4 * MB,
            multipart_chunksize=2 * MB,
            max_request_concurrency=100,
        )
        transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
            config=config,
        )
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        assert callargs_kwargs['multipart_upload_threshold'] == 4 * MB
        assert callargs_kwargs['part_size'] == 2 * MB
        assert callargs_kwargs['max_active_connections_override'] == 100

    def test_transfer_config_used_in_download_request(self):
        config = TransferConfig(
            multipart_threshold=4 * MB,
            multipart_chunksize=2 * MB,
            max_request_concurrency=100,
        )
        transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
            config=config,
        )
        future = transfer_manager.download(
            self.bucket, self.key, self.filename, {}, []
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        assert callargs_kwargs['part_size'] == 2 * MB
        assert callargs_kwargs['max_active_connections_override'] == 100
        # Config option only used for PUT requests.
        assert 'multipart_upload_threshold' not in callargs_kwargs

    def test_unset_part_size_defaults_to_none_in_upload_request(self):
        config = TransferConfig(
            multipart_chunksize=TransferConfig.UNSET_DEFAULT,
        )
        transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
            config=config,
        )
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        assert callargs_kwargs['part_size'] is None

    def test_unset_max_concurrency_defaults_to_none(self):
        config = TransferConfig(
            max_request_concurrency=TransferConfig.UNSET_DEFAULT,
        )
        transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
            config=config,
        )
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        assert callargs_kwargs['max_active_connections_override'] is None

    @mock.patch('awscrt.__version__', '0.28.0')
    def test_args_removed_if_not_min_awscrt_version(self):
        config = TransferConfig(
            max_request_concurrency=TransferConfig.UNSET_DEFAULT,
        )
        transfer_manager = s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.s3_crt_client,
            crt_request_serializer=self.request_serializer,
            config=config,
        )
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )
        future.result()

        callargs_kwargs = self.s3_crt_client.make_request.call_args[1]
        assert 'max_active_connections_override' not in callargs_kwargs


# Bound on waiting for a transfer completed from another thread, so a
# transfer that never completes fails the test instead of hanging it.
RESULT_TIMEOUT = 20


@requires_crt()
class TestCRTTransferManagerRegionRedirect(unittest.TestCase):
    def setUp(self):
        self.region = 'us-west-2'
        self.redirected_region = 'eu-central-1'
        self.bucket = 'test_bucket'
        self.key = 'test_key'
        self.content = b'my content'
        self.files = FileCreator()
        self.filename = self.files.create_file(
            'myfile', self.content, mode='wb'
        )
        self.session = Session()
        self.session.set_config_variable('region', self.region)
        self.request_serializer = s3transfer.crt.BotocoreCRTRequestSerializer(
            self.session
        )
        self.completion_threads = []

    def tearDown(self):
        self.files.remove_all()

    def _create_redirect_error(
        self, region=None, status_code=301, body=None, operation='PutObject'
    ):
        headers = [] if region is None else [('x-amz-bucket-region', region)]
        if body is None:
            body = b'<Error><Code>PermanentRedirect</Code></Error>'
        return awscrt.s3.S3ResponseError(
            code=14343,
            name='AWS_ERROR_S3_INVALID_RESPONSE_STATUS',
            message='Invalid response status from request',
            status_code=status_code,
            headers=headers,
            body=body,
            operation_name=operation,
        )

    def _create_transfer_manager(
        self, first_attempt, later_attempts=None, first_attempt_count=1
    ):
        """Create a manager whose one CRT client fails or succeeds per call.

        The first ``first_attempt_count`` requests use ``first_attempt`` and
        every later request uses ``later_attempts``, which succeeds by
        default.
        """
        attempts = [first_attempt] * first_attempt_count
        later = later_attempts or self._succeed

        def make_request(**kwargs):
            attempt = attempts.pop(0) if attempts else later
            return attempt(**kwargs)

        self.crt_client = mock.Mock(awscrt.s3.S3Client)
        self.crt_client.make_request.side_effect = make_request
        return s3transfer.crt.CRTTransferManager(
            crt_s3_client=self.crt_client,
            crt_request_serializer=self.request_serializer,
        )

    def _fail(self, error):
        def make_request(**kwargs):
            kwargs['on_done'](error=error)
            return mock.Mock(awscrt.s3.S3Request)

        return make_request

    def _fail_on_other_thread(self, error):
        def complete_request(on_done):
            self.completion_threads.append(threading.get_ident())
            on_done(error=error)

        def make_request(**kwargs):
            thread = threading.Thread(
                target=complete_request, args=(kwargs['on_done'],)
            )
            self.addCleanup(thread.join)
            thread.start()
            return mock.Mock(awscrt.s3.S3Request)

        return make_request

    def _succeed(self, **kwargs):
        if kwargs.get('recv_filepath'):
            self.files.create_file(
                kwargs['recv_filepath'], self.content, mode='wb'
            )
        kwargs['on_done'](error=None)
        return mock.Mock(awscrt.s3.S3Request)

    def _upload(self, transfer_manager, fileobj=None, extra_args=None):
        future = transfer_manager.upload(
            self.filename if fileobj is None else fileobj,
            self.bucket,
            self.key,
            extra_args or {},
            [],
        )
        future.result(timeout=RESULT_TIMEOUT)
        return future

    def _call(self, index):
        return self.crt_client.make_request.call_args_list[index].kwargs

    def _assert_sent_to_configured_region(self, call):
        self.assertEqual(
            call['request'].headers.get('host'),
            f's3.{self.region}.amazonaws.com',
        )
        # The client's default signing config applies.
        self.assertNotIn('signing_config', call)

    def _assert_sent_to_redirected_region(self, call):
        self.assertEqual(
            call['request'].headers.get('host'),
            f's3.{self.redirected_region}.amazonaws.com',
        )
        signing_config = call['signing_config']
        self.assertEqual(signing_config.region, self.redirected_region)
        self.assertEqual(
            signing_config.algorithm, awscrt.auth.AwsSigningAlgorithm.V4
        )
        self.assertFalse(signing_config.use_double_uri_encode)
        self.assertFalse(signing_config.should_normalize_uri_path)

    def test_upload_redirects_and_reuses_cached_region(self):
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(self.redirected_region))
        )
        subscriber = RecordingSubscriber()
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, [subscriber]
        )
        future.result(timeout=RESULT_TIMEOUT)

        self.assertEqual(self.crt_client.make_request.call_count, 2)
        self._assert_sent_to_configured_region(self._call(0))
        self._assert_sent_to_redirected_region(self._call(1))
        self.assertTrue(subscriber.on_done_called)

        self._upload(transfer_manager)
        self.assertEqual(self.crt_client.make_request.call_count, 3)
        self._assert_sent_to_redirected_region(self._call(2))

    def test_download_redirects_on_head_object_301(self):
        # The failure from the bug report: CRT's HeadObject gets a 301 with
        # no body. The download retries and writes one file.
        error = self._create_redirect_error(
            self.redirected_region,
            body=b'',
            operation='HeadObject',
        )
        transfer_manager = self._create_transfer_manager(self._fail(error))
        download_path = self.files.full_path('downloaded')

        future = transfer_manager.download(
            self.bucket, self.key, download_path, {}, []
        )
        future.result(timeout=RESULT_TIMEOUT)
        transfer_manager.shutdown()

        self._assert_sent_to_redirected_region(self._call(1))
        # Both attempts share a temp file, so the rename handles it.
        self.assertEqual(
            self._call(0)['recv_filepath'], self._call(1)['recv_filepath']
        )
        with open(download_path, 'rb') as f:
            self.assertEqual(f.read(), self.content)
        self.assertEqual(
            sorted(os.listdir(self.files.rootdir)), ['downloaded', 'myfile']
        )

    def test_redirect_records_response_of_retry(self):
        error = self._create_redirect_error(self.redirected_region)

        def redirect(**kwargs):
            kwargs['on_headers'](status_code=301, headers=error.headers)
            return self._fail(error)(**kwargs)

        def succeed(**kwargs):
            kwargs['on_headers'](
                status_code=200, headers=[('ETag', '"myetag"')]
            )
            return self._succeed(**kwargs)

        transfer_manager = self._create_transfer_manager(redirect, succeed)
        future = self._upload(transfer_manager)

        self.assertEqual(self.crt_client.make_request.call_count, 2)
        self.assertEqual(future.meta.response, {'ETag': '"myetag"'})

    def test_delete_redirects(self):
        transfer_manager = self._create_transfer_manager(
            self._fail(
                self._create_redirect_error(
                    self.redirected_region, operation='DeleteObject'
                )
            )
        )
        future = transfer_manager.delete(self.bucket, self.key, {}, [])
        future.result(timeout=RESULT_TIMEOUT)

        self._assert_sent_to_redirected_region(self._call(1))

    def test_upload_redirect_restores_stream_position(self):
        bodies = []

        def read_body(error):
            def make_request(**kwargs):
                bodies.append(kwargs['request'].body_stream._stream.read())
                kwargs['on_done'](error=error)
                return mock.Mock(awscrt.s3.S3Request)

            return make_request

        transfer_manager = self._create_transfer_manager(
            read_body(self._create_redirect_error(self.redirected_region)),
            read_body(None),
        )
        self._upload(transfer_manager, fileobj=io.BytesIO(self.content))

        self.assertEqual(bodies, [self.content, self.content])

    def test_upload_redirect_keeps_checksum_algorithm(self):
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(self.redirected_region))
        )
        self._upload(
            transfer_manager, extra_args={'ChecksumAlgorithm': 'sha256'}
        )

        for index in (0, 1):
            self.assertEqual(
                self._call(index)['checksum_config'].algorithm,
                awscrt.s3.S3ChecksumAlgorithm.SHA256,
            )

    def _head_bucket(self, headers=None, error=None):
        def make_request(**kwargs):
            if headers is not None:
                kwargs['on_headers'](status_code=200, headers=headers)
            s3_request = mock.Mock(awscrt.s3.S3Request)
            s3_request.finished_future = Future()
            if error is None:
                s3_request.finished_future.set_result(None)
            else:
                s3_request.finished_future.set_exception(error)
            return s3_request

        return make_request

    def _redirect_with_head_bucket(self, head_bucket):
        # The first attempt's error has no region, so HeadBucket is next.
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(region=None))
        )
        transfer_attempts = self.crt_client.make_request.side_effect

        def make_request(**kwargs):
            if kwargs.get('operation_name') == 'HeadBucket':
                return head_bucket(**kwargs)
            return transfer_attempts(**kwargs)

        self.crt_client.make_request.side_effect = make_request
        self._upload(transfer_manager)

    def test_redirect_uses_head_bucket_on_crt_client(self):
        # With no credentials in the serializer's session, HeadBucket only
        # works if the CRT client signs it.
        no_credentials = Session()
        no_credentials.set_config_variable('region', self.region)
        no_credentials.register_component(
            'credential_provider', CredentialResolver(providers=[])
        )
        self.request_serializer = s3transfer.crt.BotocoreCRTRequestSerializer(
            no_credentials
        )
        with mock.patch('botocore.endpoint.Endpoint._send') as botocore_send:
            self._redirect_with_head_bucket(
                self._head_bucket(
                    headers=[('x-amz-bucket-region', self.redirected_region)]
                )
            )

        botocore_send.assert_not_called()
        head_bucket = self._call(1)
        self.assertEqual(head_bucket['type'], awscrt.s3.S3RequestType.DEFAULT)
        self.assertEqual(head_bucket['request'].method, 'HEAD')
        self.assertIsNone(head_bucket['request'].headers.get('Authorization'))
        self.assertNotIn('signing_config', head_bucket)
        self._assert_sent_to_redirected_region(self._call(2))

    def test_redirect_reads_region_from_head_bucket_error(self):
        # HeadBucket in the wrong region fails too, but still has the header.
        self._redirect_with_head_bucket(
            self._head_bucket(
                error=self._create_redirect_error(
                    self.redirected_region, body=b'', operation='HeadBucket'
                )
            )
        )
        self._assert_sent_to_redirected_region(self._call(2))

    def test_does_not_redirect_to_region_that_failed(self):
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(self.region))
        )
        with self.assertRaises(ClientError):
            self._upload(transfer_manager)

        self.assertEqual(self.crt_client.make_request.call_count, 1)

    def test_does_not_redirect_twice(self):
        # The retry also fails with a redirect, so the transfer gives up.
        error = self._create_redirect_error(self.redirected_region)
        transfer_manager = self._create_transfer_manager(
            self._fail(error), self._fail(error)
        )
        with self.assertRaises(ClientError):
            self._upload(transfer_manager)

        self.assertEqual(self.crt_client.make_request.call_count, 2)

    def test_does_not_redirect_unrelated_error(self):
        access_denied = self._create_redirect_error(
            status_code=403,
            body=b'<Error><Code>AccessDenied</Code></Error>',
        )
        transfer_manager = self._create_transfer_manager(
            self._fail(access_denied)
        )
        with mock.patch.object(
            transfer_manager._region_redirect_policy, 'get_retry_region'
        ) as get_retry_region:
            with self.assertRaises(ClientError):
                self._upload(transfer_manager)

        get_retry_region.assert_not_called()
        self.assertEqual(self.crt_client.make_request.call_count, 1)

    def test_does_not_redirect_nonseekable_stream(self):
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(self.redirected_region))
        )
        with self.assertRaises(ClientError):
            self._upload(
                transfer_manager, fileobj=NonSeekableReader(self.content)
            )
        self.assertEqual(self.crt_client.make_request.call_count, 1)

    def test_does_not_redirect_after_progress(self):
        error = self._create_redirect_error(self.redirected_region)

        def fail_after_progress(**kwargs):
            kwargs['on_progress'](1)
            kwargs['on_done'](error=error)
            return mock.Mock(awscrt.s3.S3Request)

        transfer_manager = self._create_transfer_manager(fail_after_progress)
        with self.assertRaises(ClientError):
            self._upload(transfer_manager)
        self.assertEqual(self.crt_client.make_request.call_count, 1)

    def test_does_not_redirect_with_serializer_without_support(self):
        # Serializers that don't implement the redirect methods keep the
        # previous behavior.
        class NoRedirectSerializer(s3transfer.crt.BaseCRTRequestSerializer):
            def __init__(self, serializer):
                self._serializer = serializer

            def serialize_http_request(self, transfer_type, future):
                return self._serializer.serialize_http_request(
                    transfer_type, future
                )

            def translate_crt_exception(self, exception):
                return self._serializer.translate_crt_exception(exception)

        self.request_serializer = NoRedirectSerializer(self.request_serializer)
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(self.redirected_region))
        )
        with self.assertRaises(ClientError):
            self._upload(transfer_manager)
        self.assertEqual(self.crt_client.make_request.call_count, 1)

    def test_rename_failure_reaches_thread_waiting_in_result(self):
        waiting = threading.Event()
        callbacks = {}

        def wait_to_finish(**kwargs):
            self.files.create_file(
                kwargs['recv_filepath'], self.content, mode='wb'
            )
            callbacks['on_done'] = kwargs['on_done']
            return mock.Mock(awscrt.s3.S3Request)

        transfer_manager = self._create_transfer_manager(wait_to_finish)
        transfer_manager._osutil.rename_file = mock.Mock(
            side_effect=OSError('rename failed')
        )
        future = transfer_manager.download(
            self.bucket, self.key, self.files.full_path('downloaded'), {}, []
        )
        completion_future = future._coordinator._completion_future
        wait_for_result = completion_future.result

        def record_waiting(timeout=None):
            waiting.set()
            return wait_for_result(timeout)

        completion_future.result = record_waiting
        outcome = []

        def wait_in_result():
            try:
                future.result(timeout=RESULT_TIMEOUT)
                outcome.append('success')
            except Exception as e:
                outcome.append(e)

        waiter = threading.Thread(target=wait_in_result)
        waiter.start()
        self.assertTrue(waiting.wait(RESULT_TIMEOUT))
        callbacks['on_done'](error=None)
        waiter.join(RESULT_TIMEOUT)

        self.assertEqual(len(outcome), 1)
        self.assertIsInstance(outcome[0], OSError)

    def test_concurrent_redirects_discover_region_once(self):
        error = self._create_redirect_error(self.redirected_region)
        release = threading.Event()

        def fail_when_released(**kwargs):
            def complete_request():
                release.wait(RESULT_TIMEOUT)
                kwargs['on_done'](error=error)

            thread = threading.Thread(target=complete_request)
            self.addCleanup(thread.join)
            thread.start()
            return mock.Mock(awscrt.s3.S3Request)

        # Both transfers' first attempts fail once released.
        transfer_manager = self._create_transfer_manager(
            fail_when_released, first_attempt_count=2
        )
        with mock.patch.object(
            self.request_serializer,
            'get_bucket_region',
            wraps=self.request_serializer.get_bucket_region,
        ) as get_bucket_region:
            futures = [
                transfer_manager.upload(
                    self.filename, self.bucket, f'{self.key}-{i}', {}, []
                )
                for i in range(2)
            ]
            release.set()
            for future in futures:
                future.result(timeout=RESULT_TIMEOUT)

        self.assertEqual(get_bucket_region.call_count, 1)
        self.assertEqual(self.crt_client.make_request.call_count, 4)
        for index in (2, 3):
            self._assert_sent_to_redirected_region(self._call(index))

    def test_redirect_does_not_run_on_completion_thread(self):
        retry_threads = []

        def record_thread(**kwargs):
            retry_threads.append(threading.get_ident())
            return self._succeed(**kwargs)

        transfer_manager = self._create_transfer_manager(
            self._fail_on_other_thread(
                self._create_redirect_error(self.redirected_region)
            ),
            record_thread,
        )
        self._upload(transfer_manager)

        self.assertEqual(len(retry_threads), 1)
        self.assertNotEqual(retry_threads[0], self.completion_threads[0])

    def test_fails_with_original_error_when_redirect_thread_cannot_start(
        self,
    ):
        transfer_manager = self._create_transfer_manager(
            self._fail(self._create_redirect_error(region=None))
        )
        with mock.patch(
            's3transfer.crt.threading.Thread.start',
            side_effect=RuntimeError("can't start new thread"),
        ):
            with self.assertRaises(ClientError) as context:
                self._upload(transfer_manager)

        self.assertEqual(
            context.exception.response['Error']['Code'], 'PermanentRedirect'
        )
        # Neither HeadBucket nor a retry is sent.
        self.assertEqual(self.crt_client.make_request.call_count, 1)

    def test_cancel_reaches_retry_started_before_original_returned(self):
        original_request = mock.Mock(awscrt.s3.S3Request)
        retry_request = mock.Mock(awscrt.s3.S3Request)
        retry_started = threading.Event()
        retry_callbacks = {}
        error = self._create_redirect_error(self.redirected_region)

        def start_retry(**kwargs):
            retry_callbacks['on_done'] = kwargs['on_done']
            retry_started.set()
            return retry_request

        def redirect_before_returning(**kwargs):
            kwargs['on_done'](error=error)
            self.assertTrue(retry_started.wait(RESULT_TIMEOUT))
            return original_request

        transfer_manager = self._create_transfer_manager(
            redirect_before_returning, start_retry
        )
        future = transfer_manager.upload(
            self.filename, self.bucket, self.key, {}, []
        )
        future.cancel()

        retry_request.cancel.assert_called_once_with()
        original_request.cancel.assert_not_called()
        retry_callbacks['on_done'](error=None)
        future.result(timeout=RESULT_TIMEOUT)

    def test_completes_when_redirect_decision_raises(self):
        transfer_manager = self._create_transfer_manager(
            self._fail_on_other_thread(
                self._create_redirect_error(self.redirected_region)
            )
        )
        with mock.patch.object(
            transfer_manager._region_redirect_policy,
            'get_retry_region',
            side_effect=RuntimeError('Unexpected redirect failure'),
        ):
            # The transfer's own error surfaces, not the redirect's.
            with self.assertRaises(ClientError):
                self._upload(transfer_manager)
            transfer_manager.shutdown()

        self.assertEqual(self.crt_client.make_request.call_count, 1)
