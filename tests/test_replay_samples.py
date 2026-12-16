import json
import shutil

import pytest

from takler_test_suite.replay.samples import SAMPLES, load


def test_detached_inputs(tmp_path):
    shutil.copytree(SAMPLES, tmp_path, dirs_exist_ok=True)
    info, shape, plans = load(tmp_path)
    assert info["seed"] == 20261216
    assert shape["nodes"] == 112642
    assert [
        len(p["phases"]) for name, p in plans.items() if name.startswith("post-")
    ] == [915, 459]
    with (tmp_path / "post-flash.json").open("a") as f:
        f.write(" ")
    with pytest.raises(ValueError, match="post-flash.json.*SHA-256"):
        load(tmp_path)


@pytest.mark.parametrize(
    "name,path,value,location",
    [
        ("shape", ("nodes",), 112641, "nodes"),
        ("shape", ("group_hist", "1", 0, 2), -1, r"group_hist.1\[0\]"),
        ("shape", ("depth_hist", "3"), 1, "depth_hist.3"),
        ("post-busy", ("phases", 0), "new", r"steps\[0\] actor 0"),
        ("post-busy", ("steps", 0, 1), True, r"steps\[0\].actor"),
        ("post-busy", ("steps", 0, 1), 915, r"steps\[0\].actor"),
        ("post-busy", ("steps", 1, 0), 60, r"steps\[1\].second"),
        ("post-busy", ("steps", 0, 0), 2, r"steps\[1\].second"),
        ("post-busy", ("steps", 1, 2), "init", r"steps\[1\] actor 1"),
        ("post-busy", ("after", 0), "active", r"after\[0\]"),
        ("post-flash", ("reads", 0, 0), -1, r"reads\[0\]"),
    ],
)
def test_invalid_input_reports_filename_and_location(
    tmp_path, name, path, value, location
):
    shutil.copytree(SAMPLES, tmp_path, dirs_exist_ok=True)
    file = tmp_path / (name + ".json")
    data = json.loads(file.read_bytes())
    target = data
    for k in path[:-1]:
        target = target[k]
    target[path[-1]] = value
    file.write_text(json.dumps(data))
    with pytest.raises(ValueError, match=f"{name}.json.*{location}"):
        load(tmp_path)


def test_eps_offset_corruption_is_located(tmp_path):
    shutil.copytree(SAMPLES, tmp_path, dirs_exist_ok=True)
    file = tmp_path / "eps-reads.json"
    sample = json.loads(file.read_bytes())
    sample["offsets"]["query"][15] = 60
    file.write_text(json.dumps(sample))
    with pytest.raises(ValueError, match=r"eps-reads.json.*query\[15\]"):
        load(tmp_path)
