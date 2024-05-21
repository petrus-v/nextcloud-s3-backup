from dataclasses import field
from pathlib import Path
from typing import List

from pydantic.dataclasses import dataclass


@dataclass
class NextcloudDirectoryConfig:
    storage_id: int = None
    user_name: str = None
    bucket: Path = None
    nextcloud_path: str = None
    backup_root_path: Path = None


@dataclass
class NextCloudS3BackupConfig:
    """Config file contains tree mapping to backup"""

    backup_date_format: str = "%y%m%d-%H%M"
    excluded_mimetype_ids: List[int] = field(default_factory=list)
    s3_head_object_retries: int = 10
    """Number of retry while retrieve s3_path.stat().etag value"""
    s3_head_object_interval_s: float = 3.0
    """Number of second to wait between two try"""

    allowed_ignored_errors: int = 0
    """Number of allowed ignored errors while saving files"""

    mapping: List[NextcloudDirectoryConfig] = field(default_factory=list)
