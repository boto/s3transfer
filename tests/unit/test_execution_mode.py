# Copyright 2016 Amazon.com, Inc. or its affiliates. All Rights Reserved.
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
import threading

from s3transfer.futures import BoundedExecutor, TransferCoordinator
from s3transfer.tasks import Task
from tests import is_serial_implementation


class ThreadIdentityTask(Task):
    def _main(self):
        return threading.get_ident()


def test_executor_runs_on_the_configured_thread():
    calling_thread = threading.get_ident()
    executor = BoundedExecutor(max_size=1, max_num_threads=1)
    try:
        task = ThreadIdentityTask(TransferCoordinator())
        executing_thread = executor.submit(task).result()
    finally:
        executor.shutdown()
    assert (executing_thread == calling_thread) == bool(
        is_serial_implementation()
    )
