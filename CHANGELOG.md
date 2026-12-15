# Changelog

## v1.0.1 (2026-12-15)

### Bug Fixes

* Accumulate purge totals across all root paths and handle empty mapping
* Extract sha1 from repo_file parent and name instead of first two parts
* Use <> ALL() instead of NOT IN for excluded_mimetype_ids SQL filter
## v1.0.0 (2026-11-30)

### Build

* Migrate from poetry to uv and target python 3.13+
* Add bump-my-version and git-cliff changelog configuration

### CI

* Update GitHub Actions and pre-commit for uv and Python 3.13-3.15
* Upgrade GitHub Actions and python-semantic-release to v10.7.0
* Release on version tags via PyPI Trusted Publishing
* Use proper astral gh action version
* Remove useless workflow used for issue/label management
* Fix commitlint ESM config and drop macOS test runner

### Documentation

* Document release process with bump-my-version and uv
* Update badges, installation instructions, and Read the Docs for uv

### Features

* Use hashlib.file_digest for streaming SHA1 and Path.hardlink_to

### Miscellaneous

* Simplify pre-commit hooks and enable ruff UP/C4/T10/S rules
* Apply ruff lint/format fixes and fix README typo
* Remove useless config file
* Remove unused Sphinx docs and Read the Docs configuration

### Refactor

* Replace s3path with cloudpathlib[s3]
* Replace deprecated argparse.FileType with Path
## v0.3.0 (2024-05-21)

* document extra configuration file parameters
* add **allowed_ignored_errors** config parameter to define the
  number of errors allowed to ignores while backup-ing and do not
  interrupt on the first error.
* add retry mechanism while retrieving S3 ETAG file information

## v0.2.1 (2023-04-26)

* improving perf while backup file without sha1

  for existing etag we ensure an hardlink sha1 with
  the same inode is present, this search was perform
  using `find -inum` this is done using python.
 
## v0.2.0 (2023-04-26)

* add **nextcloud-s3-backup-purge** command to free space under repo
  directory `.data/`
 
## v0.1.0 (2023-04-05)

* Bump pre-commit hooks versions
* Use mean to compute stats and add median
* Assume we could get inconsistency data between etag and sha1 ./data
  directory to manage wrongly synchronised directory without proper
  hard links.
