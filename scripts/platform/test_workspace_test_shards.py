import unittest
from collections import Counter
from unittest.mock import patch

import run_workspace_tests_bounded as runner


def target(name, kind, **options):
    return {"name": name, "kind": [kind], "test": True, **options}


def package(name, *targets):
    return {"id": f"workspace:{name}", "name": name, "targets": targets}


class WorkspaceTestShardTests(unittest.TestCase):
    def setUp(self):
        cli = package(
            "bicdb",
            target("bicdb", "bin"),
            target("native_initial_member_restart", "test"),
            target("native_range_move_five_process", "test"),
            target("paged_recovery_cli", "test", **{"required-features": ["bench"]}),
            target("unused", "example"),
        )
        dedicated_packages = [
            package(name, target(name, "lib", doctest=True))
            for shard, names in runner.SHARD_PACKAGES.items() if shard != "cli"
            for name in sorted(names)
        ]
        excluded = [
            package(name, target(name, "lib"))
            for name in ("bicdb-core", "bicdb-sql", "bicdb-pgwire")
        ]
        self.exclusions = [pkg["name"] for pkg in excluded]
        members = [
            *dedicated_packages, *excluded, cli, package("new-member", target("new-member", "lib"))
        ]
        external = package("external", target("external", "lib"))
        self.metadata = {
            "workspace_members": [pkg["id"] for pkg in members],
            "packages": [*members, external],
        }

    def commands(self, shard):
        packages = runner.workspace_packages(self.metadata, self.exclusions, shard)
        return [tuple(argv) for _, argv in runner.cargo_test_invocations(packages, "4")]

    def test_shards_cover_the_exact_original_commands_once(self):
        commands = [
            command
            for shard in (*runner.SHARD_PACKAGES, runner.REMAINING_SHARD)
            for command in self.commands(shard)
        ]
        self.assertEqual(Counter(commands), Counter(self.commands(None)))
        self.assertEqual({command[3] for command in self.commands("remaining")}, {"new-member"})
        self.assertTrue(all(count == 1 for count in Counter(commands).values()))

    def test_cli_keeps_priority_serial_and_required_features(self):
        cli = self.commands("cli")
        self.assertEqual(cli[0][4:6], ("--test", "native_range_move_five_process"))
        self.assertEqual(cli[0][6:10], (
            "--config", "profile.dev.package.bicdb-core.opt-level=1",
            "--config", "profile.dev.package.bicdb-page.opt-level=1",
        ))
        self.assertEqual(cli[0][-1], "--test-threads=1")
        restart = next(cmd for cmd in cli if "native_initial_member_restart" in cmd)
        self.assertEqual(restart[-1], "--test-threads=1")
        recovery = next(cmd for cmd in cli if "paged_recovery_cli" in cmd)
        self.assertEqual(recovery[4:], (
            "--test", "paged_recovery_cli", "--features", "bench", "--locked",
            "--message-format=json-render-diagnostics", "--", "--test-threads=4",
        ))
        self.assertTrue(any("--doc" in cmd for cmd in self.commands("engine-consumers")))
        self.assertFalse(any("unused" in cmd for cmd in cli))

    def test_assignment_problems_fail_for_every_shard(self):
        self.exclusions.append("bicdb")
        with self.assertRaisesRegex(ValueError, "missing.*bicdb"):
            self.commands("remaining")
        self.exclusions.pop()
        overlap = {"cli": {"bicdb"}, "engine-consumers": {"bicdb"}}
        with patch.object(runner, "SHARD_PACKAGES", overlap):
            with self.assertRaisesRegex(ValueError, "duplicate.*bicdb"):
                self.commands("cli")


if __name__ == "__main__":
    unittest.main()
