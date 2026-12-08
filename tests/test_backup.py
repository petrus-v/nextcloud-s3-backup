import hashlib
import os
import shutil
from datetime import datetime
from pathlib import Path
from unittest import mock

import pytest
from botocore.exceptions import ClientError
from cloudpathlib import S3Path
from freezegun import freeze_time

from nc_s3_backup.api.backup import (
    REPOSITORY_DIRNAME,
    SNAPSHOT_DIRNAME,
    NextcloudS3Backup,
)
from nc_s3_backup.api.config import NextcloudDirectoryConfig, NextCloudS3BackupConfig
from nc_s3_backup.api.db import DaoNextcloudFiles, NextcloudFile

RAISED = 0


@pytest.fixture()
def patch_stat_result(monkeypatch):
    def patching(etag_value, raising=None, exception=None):
        global RAISED
        if not exception:
            exception = ClientError({}, "HeadObject")

        @property
        def etag(self):
            global RAISED
            if raising is not None and RAISED < raising:
                RAISED += 1
                raise exception
            return etag_value

        monkeypatch.setattr(Path, "etag", etag, raising=False)
        RAISED = 0

    return patching


@pytest.fixture()
def patch_path_get():
    """Kept for fixture compatibility; local Path downloads now use shutil.copy."""
    yield


@mock.patch("nc_s3_backup.api.backup.NextcloudS3Backup._backup_file")
@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup(dao_mock, backup_mock):
    nc_dir_conf = NextcloudDirectoryConfig(
        storage_id=2,
        user_name="pverkest",
        bucket="s3://test-bucket",
        nextcloud_path="files/",
        backup_root_path="/var/lib/backups/nextcloud/",
    )

    f1 = NextcloudFile(
        fileid=33,
        storage=2,
        path="files/some/path/to/file.txt",
        checksum="SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623",
        size=2,
    )
    f2 = NextcloudFile(
        fileid=88,
        storage=2,
        path="files/other/file.txt",
        checksum="SHA1:0d3ra5ca03e5597312d44b767b4c1394d34d14df",
        size=5,
    )
    with mock.patch(
        "nc_s3_backup.api.db.DaoNextcloudFiles.get_nc_subtree", return_value=[f1, f2]
    ):
        nc_backup = NextcloudS3Backup(
            DaoNextcloudFiles("postgres://test"),
            config=NextCloudS3BackupConfig(mapping=[nc_dir_conf]),
        )
        nc_backup.backup()
        backup_mock.mock_calls == [
            mock.call(f1, nc_dir_conf),
            mock.call(f2, nc_dir_conf),
        ]


@mock.patch("nc_s3_backup.api.backup.NextcloudS3Backup._backup_file")
@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_with_errors_raise(dao_mock, backup_mock):

    nc_dir_conf = NextcloudDirectoryConfig(
        storage_id=2,
        user_name="pverkest",
        bucket="s3://test-bucket",
        nextcloud_path="files/",
        backup_root_path="/var/lib/backups/nextcloud/",
    )

    f1 = NextcloudFile(
        fileid=1,
        storage=2,
        path="files/1.txt",
        checksum="SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623",
        size=2,
    )
    f2 = NextcloudFile(
        fileid=2,
        storage=2,
        path="files/2.txt",
        checksum="SHA1:0d3ra5ca03e5597312d44b767b4c1394d34d14df",
        size=5,
    )
    f3 = NextcloudFile(
        fileid=3,
        storage=2,
        path="files/3.txt",
        checksum="SHA1:0d3ra5ca03e5597312d44b767b4c1394d34d14df",
        size=5,
    )
    with mock.patch(
        "nc_s3_backup.api.db.DaoNextcloudFiles.get_nc_subtree",
        return_value=[f1, f2, f3],
    ):
        nc_backup = NextcloudS3Backup(
            DaoNextcloudFiles("postgres://test"),
            config=NextCloudS3BackupConfig(
                allowed_ignored_errors=2, mapping=[nc_dir_conf]
            ),
        )

        def backup_file_side_effect(nc_file, *args, **kwargs):
            raise Exception(f"Testing raising on fileid: {nc_file.fileid}")

        backup_mock.side_effect = backup_file_side_effect
        with pytest.raises(Exception, match="Testing raising on fileid: 3"):
            nc_backup.backup()


@mock.patch("nc_s3_backup.api.backup.NextcloudS3Backup._backup_file")
@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_with_errors_not_raising(dao_mock, backup_mock):

    nc_dir_conf = NextcloudDirectoryConfig(
        storage_id=2,
        user_name="pverkest",
        bucket="s3://test-bucket",
        nextcloud_path="files/",
        backup_root_path="/var/lib/backups/nextcloud/",
    )

    f1 = NextcloudFile(
        fileid=1,
        storage=2,
        path="files/1.txt",
        checksum="SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623",
        size=2,
    )
    f2 = NextcloudFile(
        fileid=2,
        storage=2,
        path="files/2.txt",
        checksum="SHA1:0d3ra5ca03e5597312d44b767b4c1394d34d14df",
        size=5,
    )
    f3 = NextcloudFile(
        fileid=3,
        storage=2,
        path="files/3.txt",
        checksum="SHA1:0d3ra5ca03e5597312d44b767b4c1394d34d14df",
        size=5,
    )
    with mock.patch(
        "nc_s3_backup.api.db.DaoNextcloudFiles.get_nc_subtree",
        return_value=[f1, f2, f3],
    ):
        nc_backup = NextcloudS3Backup(
            DaoNextcloudFiles("postgres://test"),
            config=NextCloudS3BackupConfig(
                allowed_ignored_errors=2, mapping=[nc_dir_conf]
            ),
        )

        def backup_file_side_effect(nc_file, *args, **kwargs):
            if nc_file.fileid in [
                2,
            ]:
                raise Exception(f"Testing raising on fileid: {nc_file.fileid}")
            return

        backup_mock.side_effect = backup_file_side_effect
        nc_backup.backup()
        backup_mock.mock_calls == [
            mock.call(f1, nc_dir_conf),
            mock.call(f2, nc_dir_conf),
            mock.call(f3, nc_dir_conf),
        ]


def _test_backup_file(
    test_dir,
    s3_present=True,
    repo_present=False,
    etag_repo_present=False,
    etag_is_hard_linked=True,
    etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
    checksum="SHA1:ba8607f049f59aeadcff2adb9fae48d0cf16b4ad",
    content=b"Binary file contents",
):
    bucket = test_dir / "bucket-test"
    bucket.mkdir(parents=True, exist_ok=True)
    fake_file = test_dir / "test-content-file"
    fake_file.write_bytes(content)
    root_backup = test_dir / "var" / "backup"
    assert not root_backup.exists()

    nc_dir_conf = NextcloudDirectoryConfig(
        storage_id=2,
        user_name="pverkest",
        bucket=bucket,
        nextcloud_path="files/",
        backup_root_path=root_backup,
    )
    f1 = NextcloudFile(
        fileid=33,
        storage=2,
        path="files/some/path/to/file.txt",
        checksum=checksum,
        size=fake_file.stat().st_size,
    )
    sha1 = hashlib.sha1(fake_file.read_bytes()).hexdigest()  # nosec
    sha1_dir = root_backup / REPOSITORY_DIRNAME / "sha1"
    sha1_dir.mkdir(parents=True, exist_ok=True)
    expected_repo_file = sha1_dir / sha1[:2] / sha1[2:]
    if repo_present:
        expected_repo_file.parent.mkdir(parents=True, exist_ok=True)
        os.link(fake_file, expected_repo_file)

    expected_etag_repo_file = (
        root_backup
        / REPOSITORY_DIRNAME
        / "etag"
        / "dd"
        / "0a2a1748da571835f70c95340aa6a7-2"
    )
    if etag_repo_present:
        expected_etag_repo_file.parent.mkdir(parents=True, exist_ok=True)
        if etag_is_hard_linked:
            os.link(fake_file, expected_etag_repo_file)
        else:
            shutil.copy(fake_file, expected_etag_repo_file)

    nc_backup = NextcloudS3Backup(
        DaoNextcloudFiles("postgres://test"),
        config=NextCloudS3BackupConfig(
            mapping=[nc_dir_conf],
            backup_date_format="%y",
            s3_head_object_interval_s=0.01,
        ),
    )
    nc_backup.populate_sha1_file_per_inode(nc_dir_conf)
    local_file = (
        root_backup
        / SNAPSHOT_DIRNAME
        / datetime.now().strftime("%y")
        / "pverkest"
        / "files/some/path/to/file.txt"
    )
    s3_path = bucket / "urn:oid:33"
    if s3_present:
        os.link(fake_file, s3_path)

    assert s3_path.exists() == s3_present
    assert expected_repo_file.exists() == repo_present
    assert not local_file.exists()

    method_res = nc_backup._backup_file(f1, nc_dir_conf)
    return method_res, s3_path, expected_repo_file, local_file, expected_etag_repo_file


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_new_file(dao_mock, tmpdir, patch_path_get):
    res, s3, sha1_repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)), s3_present=True, repo_present=False
    )
    assert res == local
    assert s3.exists()
    assert sha1_repo.exists()
    assert sha1_repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert not etag_repo.exists()
    assert sha1_repo.stat().st_ino == local.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_present_file_create_link(dao_mock, tmpdir, patch_path_get):
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)), s3_present=True, repo_present=True
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert not etag_repo.exists()
    assert repo.stat().st_ino == local.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_ignore_missing_s3_file_data_exists(dao_mock, tmpdir, patch_path_get):
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)), s3_present=False, repo_present=True
    )
    assert res == local
    assert not s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert not etag_repo.exists()
    assert repo.stat().st_ino == local.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_ignore_missing_s3_file_data_not_exists(dao_mock, tmpdir, patch_path_get):
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)), s3_present=False, repo_present=False
    )
    assert res is None
    assert not s3.exists()
    assert not repo.exists()
    assert not local.exists()
    assert not etag_repo.exists()


@mock.patch("nc_s3_backup.api.db.Dao")
def test_download_sha1_mismatch(dao_mock, tmpdir, patch_path_get):
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)), s3_present=True, repo_present=False, checksum="SHA1:wrong"
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert not etag_repo.exists()
    assert repo.stat().st_ino == local.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_new_file_without_sha1_etag(
    dao_mock, tmpdir, patch_path_get, patch_stat_result
):
    patch_stat_result("dd0a2a1748da571835f70c95340aa6a7-2")
    res, s3, sha1_repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=False,
        etag_repo_present=False,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum="",
    )
    assert res == local
    assert s3.exists()
    assert sha1_repo.exists()
    assert sha1_repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert etag_repo.exists()
    assert etag_repo.is_file()
    assert sha1_repo.stat().st_ino == local.stat().st_ino == etag_repo.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_without_sha1_etag_sha1_present_file_create_link(
    dao_mock, tmpdir, patch_path_get, patch_stat_result
):
    patch_stat_result("dd0a2a1748da571835f70c95340aa6a7-2")
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=True,
        etag_repo_present=False,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum="",
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert etag_repo.exists()
    assert etag_repo.is_file()
    assert repo.stat().st_ino == local.stat().st_ino == etag_repo.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_without_sha1_etag_sha1_present_file_create_link_with_retry(
    dao_mock, tmpdir, patch_path_get, patch_stat_result
):
    patch_stat_result(
        "dd0a2a1748da571835f70c95340aa6a7-2",
        raising=2,
    )
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=True,
        etag_repo_present=False,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum="",
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert etag_repo.exists()
    assert etag_repo.is_file()
    assert repo.stat().st_ino == local.stat().st_ino == etag_repo.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_without_sha1_etag_sha1_present_but_s3_not_found(
    dao_mock, tmpdir, patch_path_get, patch_stat_result
):
    patch_stat_result(
        "dd0a2a1748da571835f70c95340aa6a7-2",
        raising=12,
    )
    with pytest.raises(ClientError, match="Unknown"):
        res, s3, repo, local, etag_repo = _test_backup_file(
            Path(str(tmpdir)),
            s3_present=True,
            repo_present=True,
            etag_repo_present=False,
            etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
            checksum="",
        )


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_without_sha1_etag_sha1_and_etag_present_file_create_link(
    dao_mock, tmpdir, patch_path_get, patch_stat_result
):
    patch_stat_result("dd0a2a1748da571835f70c95340aa6a7-2")
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=True,
        etag_repo_present=True,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum="",
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert etag_repo.exists()
    assert etag_repo.is_file()
    assert repo.stat().st_ino == local.stat().st_ino == etag_repo.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_inconsistency_data(dao_mock, tmpdir, patch_path_get, patch_stat_result):
    """Assume etag and sha1 are present but without hard link
    probably due to some badly sync data between serveurs
    """
    patch_stat_result("dd0a2a1748da571835f70c95340aa6a7-2")
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=True,
        etag_repo_present=True,
        etag_is_hard_linked=False,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum=None,
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert etag_repo.exists()
    assert etag_repo.is_file()
    assert repo.stat().st_ino == local.stat().st_ino == etag_repo.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_without_sha1_repo_not_present_etag_present(
    dao_mock, tmpdir, patch_path_get, patch_stat_result
):
    patch_stat_result("dd0a2a1748da571835f70c95340aa6a7-2")
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=False,
        etag_repo_present=True,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum=None,
    )
    assert res == local
    assert s3.exists()
    assert repo.exists()
    assert repo.is_file()
    assert local.exists()
    assert local.is_file()
    assert etag_repo.exists()
    assert etag_repo.is_file()
    assert repo.stat().st_ino == local.stat().st_ino == etag_repo.stat().st_ino


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_without_sha1_ignore_missing_s3_file_data_not_exists(
    dao_mock, tmpdir, patch_path_get
):
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=False,
        repo_present=False,
        etag_repo_present=False,
        etag="ETAG:dd0a2a1748da571835f70c95340aa6a7-2",
        checksum="",
    )
    assert res is None
    assert not s3.exists()
    assert not repo.exists()
    assert not local.exists()
    assert not etag_repo.exists()


@mock.patch("nc_s3_backup.api.db.Dao")
def test_empty_content_do_not_create_data_file_nor_hardlink(
    dao_mock, tmpdir, patch_path_get
):
    """Due to https://github.com/nextcloud/desktop/issues/4909 issue
    on nextcloud client where software use only resource fork to save
    data we are getting a lot of empty file. Knowing empty file is yet
    interessing as file placeholder so we won't create hardlink but
    only touch file to create empty file inplace"""
    res, s3, repo, local, etag_repo = _test_backup_file(
        Path(str(tmpdir)),
        s3_present=True,
        repo_present=False,
        etag_repo_present=False,
        checksum="SHA1:da39a3ee5e6b4b0d3255bfef95601890afd80709",
        content=b"",
    )
    assert res == local
    assert s3.exists()
    assert not repo.exists()
    assert not etag_repo.exists()
    assert local.exists()


@mock.patch("nc_s3_backup.api.db.Dao")
def test_current_backup_formatted_date(dao_mock):
    nc_backup = NextcloudS3Backup(
        DaoNextcloudFiles("postgres://test"),
        config=NextCloudS3BackupConfig(
            mapping=[],
            backup_date_format="%d at %H:%M",
        ),
    )
    with freeze_time("1984-06-15 14:18"):
        assert nc_backup.current_backup_formatted_date == "15 at 14:18"

    # next call should keep first time
    with freeze_time("1985-07-16 15:19"):
        assert nc_backup.current_backup_formatted_date == "15 at 14:18"


@mock.patch("nc_s3_backup.api.db.Dao")
def test_get_s3_stat_etag_strips_quotes(dao_mock, patch_stat_result, tmp_path):
    patch_stat_result('"dd0a2a1748da571835f70c95340aa6a7-2"')
    nc_backup = NextcloudS3Backup(
        DaoNextcloudFiles("postgres://test"),
        config=NextCloudS3BackupConfig(mapping=[], s3_head_object_interval_s=0.01),
    )
    assert nc_backup._get_s3_stat_etag(tmp_path) == "dd0a2a1748da571835f70c95340aa6a7-2"


@mock.patch("nc_s3_backup.api.db.Dao")
def test_download_s3_file_uses_cloudpath_download_to(dao_mock, tmp_path):
    nc_backup = NextcloudS3Backup(
        DaoNextcloudFiles("postgres://test"),
        config=NextCloudS3BackupConfig(mapping=[]),
    )
    s3_path = S3Path("s3://test-bucket/urn:oid:42")
    dest = tmp_path / "downloaded"
    with mock.patch.object(S3Path, "download_to") as mock_download_to:
        nc_backup._download_s3_file(s3_path, dest)
        mock_download_to.assert_called_once_with(dest)


def test_compute_sha1_streams_file(tmp_path):
    sample = tmp_path / "sample.bin"
    content = b"streaming sha1 test payload" * 1024
    sample.write_bytes(content)
    expected = f"SHA1:{hashlib.sha1(content).hexdigest()}"
    with mock.patch.object(
        Path,
        "read_bytes",
        side_effect=AssertionError("read_bytes should not be called"),
    ):
        assert NextcloudS3Backup._compute_sha1(sample) == expected


@mock.patch("nc_s3_backup.api.db.Dao")
def test_backup_with_existing_etag_extracts_full_sha1_checksum(dao_mock, tmp_path):
    content = b"existing etag linked to sha1 repo file"
    expected_sha1 = hashlib.sha1(content).hexdigest()
    etag_value = "dd0a2a1748da571835f70c95340aa6a7-2"

    root_backup = tmp_path / "var" / "backup"
    sha1_file = (
        root_backup
        / REPOSITORY_DIRNAME
        / "sha1"
        / expected_sha1[:2]
        / expected_sha1[2:]
    )
    sha1_file.parent.mkdir(parents=True, exist_ok=True)
    sha1_file.write_bytes(content)

    etag_file = (
        root_backup / REPOSITORY_DIRNAME / "etag" / etag_value[:2] / etag_value[2:]
    )
    etag_file.parent.mkdir(parents=True, exist_ok=True)
    etag_file.hardlink_to(sha1_file)

    dir_config = NextcloudDirectoryConfig(
        storage_id=2,
        user_name="pverkest",
        bucket=tmp_path / "bucket",
        nextcloud_path="files/",
        backup_root_path=root_backup,
    )
    nc_file = NextcloudFile(
        fileid=33,
        storage=2,
        path="files/doc.txt",
        checksum="",
        size=len(content),
    )
    nc_backup = NextcloudS3Backup(
        DaoNextcloudFiles("postgres://test"),
        config=NextCloudS3BackupConfig(mapping=[dir_config]),
    )
    nc_backup.populate_sha1_file_per_inode(dir_config)

    repo_file = nc_backup._backup_file_with_etag(
        nc_file, dir_config, dir_config.bucket / "urn:oid:33", f"ETAG:{etag_value}"
    )
    assert repo_file == sha1_file
    assert nc_file.checksum == f"SHA1:{expected_sha1}"
