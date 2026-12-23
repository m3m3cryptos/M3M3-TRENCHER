from contextlib import redirect_stderr, redirect_stdout
import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from m3m3.core import config as canonical
from scanner import config as legacy


class ConfigBoundaryTests(unittest.TestCase):
    def test_legacy_facade_matches_canonical_paths(self):
        self.assertEqual(legacy.PROJECT_DIR, canonical.PROJECT_DIR)
        self.assertEqual(legacy.DATA_DIR, canonical.DATA_DIR)
        self.assertEqual(legacy.DB_PATH, canonical.DB_PATH)
        self.assertEqual(legacy.RAW_DIR, canonical.RAW_DIR)

    def test_legacy_facade_exposes_tracking_settings(self):
        for name in (
            "TRACKING_HOURS",
            "VERY_YOUNG_MINUTES",
            "YOUNG_MINUTES",
            "MEDIUM_MINUTES",
            "OLD_MINUTES",
            "VERY_YOUNG_BUDGET",
            "ANCIENT_BUDGET",
        ):
            self.assertEqual(getattr(legacy, name), getattr(canonical, name))

    def test_subprocess_environment_is_available_from_both_boundaries(self):
        self.assertIs(legacy.subprocess_environment, canonical.subprocess_environment)


class LocalEnvLoadingTests(unittest.TestCase):
    @staticmethod
    def _env_file(directory: str, content: str) -> Path:
        path = Path(directory) / ".env"
        path.write_text(content, encoding="utf-8")
        return path

    def test_repository_root_is_the_only_automatic_env_location(self):
        self.assertEqual(canonical.ENV_FILE, canonical.PROJECT_DIR / ".env")

    def test_existing_process_environment_has_priority(self):
        variable = "M3M3_TEST_ENV_PRIORITY"
        with tempfile.TemporaryDirectory() as directory:
            env_file = self._env_file(directory, f"{variable}=from-dotenv\n")
            with (
                patch.object(canonical, "ENV_FILE", env_file),
                patch.dict(os.environ, {variable: "from-process"}, clear=False),
            ):
                canonical._load_local_env()
                self.assertEqual(os.environ[variable], "from-process")

    def test_env_file_loads_without_printing_secret_values(self):
        variable = "M3M3_TEST_DOTENV_SECRET"
        secret = "fixture-secret-must-not-be-printed"
        stdout = io.StringIO()
        stderr = io.StringIO()
        with tempfile.TemporaryDirectory() as directory:
            env_file = self._env_file(directory, f"{variable}={secret}\n")
            with (
                patch.object(canonical, "ENV_FILE", env_file),
                patch.dict(os.environ, {}, clear=False),
                redirect_stdout(stdout),
                redirect_stderr(stderr),
            ):
                os.environ.pop(variable, None)
                self.assertTrue(canonical._load_local_env())
                self.assertEqual(os.environ[variable], secret)

        self.assertNotIn(secret, stdout.getvalue())
        self.assertNotIn(secret, stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
