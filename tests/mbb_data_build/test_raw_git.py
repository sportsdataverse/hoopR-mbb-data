"""When raw.githubusercontent.com refuses, files are read with git: from real repositories on disk, never the network."""

import subprocess

import pytest
import requests
from mbb_data_build import ingest, raw_git

URL = "https://raw.githubusercontent.com/sdv/raw/main/"


def _git(cwd, *args):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def origin(tmp_path, monkeypatch):
    """A repository with two games that ``raw_git`` clones as if it were github.com, and a host that answers 503."""
    repo = tmp_path / "origin"
    games = repo / "mbb/json/final"
    games.mkdir(parents=True)
    (games / "1.json").write_bytes(b'{"id": 1, "name": "Jos\xc3\xa9"}\r\n')
    (games / "2.json").write_bytes(b'{"id": 2}')
    _git(repo, "init", "--quiet", "-b", "main")
    _git(repo, "config", "uploadpack.allowFilter", "true")
    _git(repo, "config", "uploadpack.allowAnySHA1InWant", "true")
    _git(repo, "config", "core.autocrlf", "false")
    _git(repo, "add", ".")
    _git(repo, "commit", "--quiet", "-m", "games")

    asked = []

    class Refusal:
        status_code, content, headers, text = 503, b"", {}, ""

    def get(url, **kw):
        asked.append(url)
        return Refusal()

    clone = raw_git._Clone("sdv", "raw", "main")
    clone.url = repo.as_uri()
    monkeypatch.setattr(raw_git, "_clones", {("sdv", "raw", "main"): clone})
    monkeypatch.setattr(raw_git, "_refused", False)
    monkeypatch.setattr(raw_git, "_sleep", lambda s: None)
    monkeypatch.setattr(ingest, "_sleep", lambda s: None)
    monkeypatch.setattr(requests, "get", get)
    monkeypatch.delenv("HOOPR_MBB_HTTP_ATTEMPTS", raising=False)
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "file")  # git downloads a missing file over https only, by default
    monkeypatch.setenv("HOOPR_MBB_CACHE", str(tmp_path / "cache"))
    return repo, clone, asked


def test_a_refused_file_is_read_with_git_byte_for_byte(origin):
    _, _, asked = origin
    assert ingest._http_get_bytes(URL + "mbb/json/final/1.json") == b'{"id": 1, "name": "Jos\xc3\xa9"}\r\n'
    assert len(asked) == ingest._HTTP_ATTEMPTS


def test_after_one_refusal_the_host_is_not_asked_again(origin):
    _, _, asked = origin
    ingest._http_get_bytes(URL + "mbb/json/final/1.json")
    asked.clear()
    assert ingest.read_final(2, raw_root=URL.rstrip("/")) == {"id": 2}
    assert asked == []


def test_a_file_the_branch_does_not_hold_is_absent(origin):
    assert ingest._http_get_bytes(URL + "mbb/json/final/3.json") is None


def test_only_the_files_asked_for_are_downloaded(origin):
    _, clone, _ = origin
    ingest._http_get_bytes(URL + "mbb/json/final/1.json")
    held = subprocess.run(
        ["git", "rev-list", "--objects", "--all", "--missing=print"], cwd=clone._dir(), check=True, capture_output=True
    ).stdout.decode()
    assert sum(line.startswith("?") for line in held.splitlines()) == 1


def test_a_repository_git_cannot_clone_is_a_failed_read(origin, tmp_path):
    _, clone, _ = origin
    clone.url = (tmp_path / "nowhere").as_uri()
    with pytest.raises(ingest.RawFetchError, match="HTTP 503 after 5 attempts, and git fetch failed 4 times"):
        ingest._http_get_bytes(URL + "mbb/json/final/1.json")
    with pytest.raises(ingest.RawFetchError, match="git fetch failed"):
        ingest.read_final(2, raw_root=URL.rstrip("/"))


def test_a_file_git_cannot_download_is_a_failed_read_not_an_absent_one(origin):
    repo, clone, _ = origin
    clone._dir()  # the clone lists both games and holds neither
    repo.rename(repo.with_name("gone"))
    with pytest.raises(ingest.RawFetchError, match="git cat-file failed"):
        ingest._http_get_bytes(URL + "mbb/json/final/1.json")
    assert not (ingest._cache_root() / "mbb/json/final/1.json").exists()


def test_a_build_stops_when_the_host_and_git_both_fail(origin, tmp_path):
    from mbb_data_build.build import SeasonBuildError, build_season

    _, clone, _ = origin
    clone.url = (tmp_path / "nowhere").as_uri()
    with pytest.raises(SeasonBuildError, match="schedule could not be read"):
        build_season("pbp", 2027, base=tmp_path / "out", raw_root=URL.rstrip("/"))
    assert not list((tmp_path / "out").rglob("*.parquet"))


def test_other_addresses_are_never_read_with_git(origin):
    with pytest.raises(ingest.RawFetchError, match="HTTP 503 after 5 attempts$"):
        ingest._http_get_bytes("https://api.github.com/repos/sdv/raw/contents/mbb/json")
    assert not raw_git.handles("https://raw.githubusercontent.com/sdv/raw/main")
