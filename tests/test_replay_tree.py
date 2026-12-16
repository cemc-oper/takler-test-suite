import pytest

from takler_test_suite.replay.tree import MARKER, SMALL, SMOKE, build, verify_tree


def test_small_tree_has_repeatable_paths_and_declared_fields():
    tree = build(SMALL, SMOKE)
    second = build(SMALL, SMOKE)
    assert [a.node_path for a in tree.actors] == [a.node_path for a in second.actors]
    assert tree.actors[0].find_event("e1").value is False
    assert tree.actors[2].find_user_parameter(MARKER).value == "unset"
    assert tree.idle.find_user_parameter(MARKER) is None
    assert tree.idle.try_no == 0
    tree.actors[2].find_user_parameter(MARKER).value = "changed"
    with pytest.raises(ValueError, match="marker"):
        verify_tree(tree, SMALL, SMOKE)


def test_idle_leaf_is_reserved():
    with pytest.raises(ValueError, match="idle task"):
        build(SMALL, dict(SMOKE, phases=["new"] * 12))
