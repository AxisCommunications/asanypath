# Copyright (C) 2026 Axis Communications AB, Lund, Sweden
#
# Use of this source code is governed by an MIT-style
# license that can be found in the LICENSE file or at
# https://opensource.org/licenses/MIT.

"""Shared backend factories for tests."""

from asanypath.azure import AzurePath
from asanypath.gcs import GCSPath
from asanypath.s3 import S3Path


def make_s3path(path: str = "s3://mybucket/mykey", **kwargs) -> S3Path:
    defaults = dict(
        endpoint_url="https://s3.amazonaws.com",
        aws_region="us-east-1",
        aws_access_key_id="AKIAIOSFODNN7EXAMPLE",
        aws_secret_access_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
        aws_session_token=None,
    )
    defaults.update(kwargs)
    return S3Path(path, **defaults)


def make_azure_path(
    path: str = "az://container/blob/file.txt",
    account_name: str = "devstoreaccount1",
    account_key: str = (
        "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
    ),
    endpoint_url: str = "https://devstoreaccount1.blob.core.windows.net",
    **kwargs,
) -> AzurePath:
    defaults = dict(account_name=account_name, account_key=account_key, endpoint_url=endpoint_url)
    defaults.update(kwargs)
    return AzurePath(path, **defaults)


def make_gcs_path(
    path: str = "gs://bucket/object/file.txt",
    project_id: str = "test-project",
    endpoint_url: str = "https://storage.googleapis.com",
    access_token: str = "test-token",
    **kwargs,
) -> GCSPath:
    defaults = dict(project_id=project_id, endpoint_url=endpoint_url, access_token=access_token)
    defaults.update(kwargs)
    return GCSPath(path, **defaults)
