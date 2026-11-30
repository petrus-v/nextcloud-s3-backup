from dataclasses import field
from pathlib import Path
from typing import Annotated, List, Optional, Union

from cloudpathlib import AnyPath, CloudPath
from pydantic import BeforeValidator, ConfigDict, PlainSerializer
from pydantic.dataclasses import dataclass

PathLike = Union[CloudPath, Path]


def _parse_any_path(value: Union[str, Path, CloudPath, None]) -> Optional[PathLike]:
    if value is None or isinstance(value, (Path, CloudPath)):
        return value
    return AnyPath(value)


def _serialize_any_path(value: Optional[PathLike]) -> Optional[str]:
    if value is None:
        return None
    return str(value)


AnyPathField = Annotated[
    Optional[PathLike],
    BeforeValidator(_parse_any_path),
    PlainSerializer(_serialize_any_path, return_type=Optional[str]),
]


@dataclass(config=ConfigDict(arbitrary_types_allowed=True))
class NextcloudDirectoryConfig:
    storage_id: Optional[int] = None
    user_name: Optional[str] = None
    bucket: AnyPathField = None
    nextcloud_path: Optional[str] = None
    backup_root_path: Optional[Path] = None


@dataclass(config=ConfigDict(arbitrary_types_allowed=True))
class NextCloudS3BackupConfig:
    """Config file contains tree mapping to backup"""

    backup_date_format: str = "%y%m%d-%H%M"
    excluded_mimetype_ids: List[int] = field(default_factory=list)
    s3_head_object_retries: int = 10
    """Number of retry while retrieve s3_path.etag value"""
    s3_head_object_interval_s: float = 3.0
    """Number of second to wait between two try"""

    allowed_ignored_errors: int = 0
    """Number of allowed ignored errors while saving files"""

    mapping: List[NextcloudDirectoryConfig] = field(default_factory=list)
