from __future__ import annotations

import pytest

from tremula import ClientError, InvalidPathError, ShardRouter


class TestShardRouterVectors:
    """All 4 official FNV-1a 64-bit slot routing test vectors."""

    @pytest.fixture
    def router(self) -> ShardRouter:
        return ShardRouter(slot_count=256, default_depth=1, rules={"sessions": 2})

    @pytest.mark.parametrize(
        ("path", "expected_slot", "expected_owner"),
        [
            ("counter", 99, "counter"),
            ("users.42.name", 51, "users"),
            ("sessions.s1.user", 140, "sessions.s1"),
            ("sessions.s2", 165, "sessions.s2"),
        ],
    )
    def test_official_vectors(
        self,
        router: ShardRouter,
        path: str,
        expected_slot: int,
        expected_owner: str,
    ) -> None:
        res = router.route(path)
        assert res.single_shard is True
        assert res.slot == expected_slot
        assert res.owner_key == expected_owner

    def test_scatter_on_root_and_shallow_paths(self, router: ShardRouter) -> None:
        for path in ("", ".", "sessions", "*", "[0]"):
            res = router.route(path)
            assert res.single_shard is False
            assert res.slot is None
            assert res.owner_key is None

    def test_leading_keys_stop_before_expressions(self, router: ShardRouter) -> None:
        assert router.route("sessions.s1.cart[?(@.qty > 1)].sku").slot == 140
        assert router.route("sessions.s1..name").slot == 140
        assert router.route("sessions.s1.*").slot == 140
        assert router.route("users[0].name").slot == 51
        assert router.route("sessions..id").slot is None

    def test_longest_prefix_rule_wins(self) -> None:
        router = ShardRouter(
            slot_count=256,
            default_depth=1,
            rules={"tenants": 2, "tenants.sessions": 3},
        )
        assert router.route("tenants.acme.profile").owner_key == "tenants.acme"
        assert router.route("tenants.sessions").single_shard is False
        assert router.route("tenants.sessions.s1").owner_key == "tenants.sessions.s1"

    def test_rule_management_and_validation(self) -> None:
        router = ShardRouter(slot_count=256)
        router.set_depth("org", 2)
        assert router.rules == {"org": 2}
        assert router.remove_depth("org") is True
        assert router.remove_depth("org") is False

        with pytest.raises(InvalidPathError):
            router.set_depth("a.*.b", 3)
        with pytest.raises(ClientError):
            router.set_depth("a.b", 1)
