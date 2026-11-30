from dataclasses import field
from pathlib import Path
from typing import Annotated

from cloudpathlib import AnyPath, CloudPath
from pydantic import BeforeValidator, ConfigDict, PlainSerializer
from pydantic.dataclasses import dataclass

PathLike = CloudPath | Path


def _parse_any_path(value: str | Path | CloudPath | None) -> PathLike | None:
    if value is None or isinstance(value, (Path, CloudPath)):
        return value
    return AnyPath(value)


def _serialize_any_path(value: PathLike | None) -> str | None:
    if value is None:
        return None
    return str(value)


AnyPathField = Annotated[
    PathLike | None,
    BeforeValidator(_parse_any_path),
    PlainSerializer(_serialize_any_path, return_type=str | None),
]


@dataclass(config=ConfigDict(arbitrary_types_allowed=True))
class NextcloudDirectoryConfig:
    storage_id: int | None = None
    user_name: str | None = None
    bucket: AnyPathField = None
    nextcloud_path: str | None = None
    backup_root_path: Path | None = None


@dataclass(config=ConfigDict(arbitrary_types_allowed=True))
class NextCloudS3BackupConfig:
    """Config file contains tree mapping to backup"""

    backup_date_format: str = "%y%m%d-%H%M"
    excluded_mimetype_ids: list[int] = field(default_factory=list)
    s3_head_object_retries: int = 10
    """Number of retry while retrieve s3_path.etag value"""
    s3_head_object_interval_s: float = 3.0
    """Number of second to wait between two try"""

    allowed_ignored_errors: int = 0
    """Number of allowed ignored errors while saving files"""

    mapping: list[NextcloudDirectoryConfig] = field(default_factory=list)
