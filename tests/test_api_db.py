from unittest import mock

from psycopg2.extensions import adapt

from nc_s3_backup.api.db import DaoNextcloudFiles, NextcloudFile


def test_nc_file():
    nc_file = NextcloudFile(
        fileid=33,
        storage=99,
        path="/files/some/path/to/file.txt",
        checksum="SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623",
        size=23,
    )
    assert str(nc_file.hash_path) == "sha1/00/dea5ca03e5597312d44b767b4c1394d34d1623"


def test_str():
    assert (
        str(
            NextcloudFile(
                fileid=33,
                storage=99,
                path="/files/some/path/to/file.txt",
                checksum="SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623",
                size=23,
            )
        )
        == "NextcloudFile(fileid=33, storage=99, path='/files/some/path/to/file.txt', checksum='SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623', size=23)"
    )


def test_get_nc_subtree_with_empty_excluded_mimetype():
    cursor = mock.MagicMock()
    cursor.fetchall.return_value = [
        (33, 2, "files/test.txt", "SHA1:00dea5ca03e5597312d44b767b4c1394d34d1623", 23)
    ]
    with mock.patch.object(DaoNextcloudFiles, "open_cnx_cursor"):
        dao = DaoNextcloudFiles("postgres://test")
        dao._cr = cursor
        files = dao.get_nc_subtree(
            storage_id=2, root_path="files/", excluded_mimetype=[]
        )

    assert len(files) == 1
    query, params = cursor.execute.call_args.args
    rendered_sql = query % {k: adapt(v).getquoted().decode() for k, v in params.items()}
    assert "NOT IN ()" not in rendered_sql
    assert "<> ALL('{}')" in rendered_sql
    assert isinstance(params["excluded_mimetype"], list)
