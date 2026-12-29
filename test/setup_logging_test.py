import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from helpers import unittest

from luigi.configuration import LuigiConfigParser, LuigiTomlParser, get_config
from luigi.interface import core
from luigi.setup_logging import DaemonLogging, InterfaceLogging


class TestDaemonLogging(unittest.TestCase):
    cls = DaemonLogging

    def setUp(self):
        self.cls._configured = False

    def tearDown(self):
        self.cls._configured = False
        self.cls.config = get_config()

    def test_cli(self):
        opts = type("opts", (), {})

        opts.background = True
        result = self.cls._cli(opts)
        self.assertTrue(result)

        opts.background = False
        opts.logdir = "./tests/"
        result = self.cls._cli(opts)
        self.assertTrue(result)

        opts.background = False
        opts.logdir = False
        result = self.cls._cli(opts)
        self.assertFalse(result)

    def test_section(self):
        self.cls.config = {
            "logging": {
                "version": 1,
                "disable_existing_loggers": False,
                "formatters": {
                    "mockformatter": {
                        "format": "{levelname}: {message}",
                        "style": "{",
                        "datefmt": "%Y-%m-%d %H:%M:%S",
                    },
                },
                "handlers": {
                    "mockhandler": {
                        "class": "logging.StreamHandler",
                        "level": "INFO",
                        "formatter": "mockformatter",
                    },
                },
                "loggers": {
                    "mocklogger": {
                        "handlers": ("mockhandler",),
                        "level": "INFO",
                        "disabled": False,
                        "propagate": False,
                    },
                },
            },
        }
        result = self.cls._section(None)
        self.assertTrue(result)

        self.cls.config = LuigiTomlParser()
        self.cls.config.read(["./test/testconfig/luigi_logging.toml"])
        result = self.cls._section(None)
        self.assertTrue(result)

        self.cls.config = {}
        result = self.cls._section(None)
        self.assertFalse(result)

    def test_section_cfg(self):
        self.cls.config = LuigiConfigParser.instance()
        result = self.cls._section(None)
        self.assertFalse(result)

    def test_cfg(self):
        self.cls.config = LuigiTomlParser()
        self.cls.config.data = {}
        result = self.cls._conf(None)
        self.assertFalse(result)

        self.cls.config.data = {"core": {"logging_conf_file": "./blah"}}
        with self.assertRaises(OSError):
            self.cls._conf(None)

        self.cls.config.data = {
            "core": {
                "logging_conf_file": "./test/testconfig/logging.cfg",
            }
        }
        result = self.cls._conf(None)
        self.assertTrue(result)

    def test_default(self):
        result = self.cls._default(None)
        self.assertTrue(result)


class TestInterfaceLogging(TestDaemonLogging):
    cls = InterfaceLogging

    def test_cli(self):
        opts = type("opts", (), {})
        result = self.cls._cli(opts)
        self.assertFalse(result)

    # test_section inherited from TestDaemonLogging

    def test_cfg(self):
        self.cls.config = LuigiTomlParser()
        self.cls.config.data = {}

        opts = type("opts", (), {})
        opts.logging_conf_file = ""
        result = self.cls._conf(opts)
        self.assertFalse(result)

        opts.logging_conf_file = "./blah"
        with self.assertRaises(OSError):
            self.cls._conf(opts)

        opts.logging_conf_file = "./test/testconfig/logging.cfg"
        result = self.cls._conf(opts)
        self.assertTrue(result)

    def test_default(self):
        opts = type("opts", (), {})
        opts.log_level = "INFO"
        result = self.cls._default(opts)
        self.assertTrue(result)


class TestLoggingFileDefaults(unittest.TestCase):
    logging_conf = "./test/testconfig/logging.cfg"
    defaults = {"logfilename": "/tmp/luigi-test.log"}

    def test_daemon_defaults_from_ini(self):
        config = LuigiConfigParser()
        config.read_dict({"core": {"logging_conf_file": self.logging_conf, "logging_conf_defaults": '{"logfilename": "/tmp/luigi-test.log"}'}})
        with patch.object(DaemonLogging, "config", config), patch("logging.config.fileConfig") as file_config:
            self.assertTrue(DaemonLogging._conf(None))
            file_config.assert_called_once_with(self.logging_conf, defaults=self.defaults)

    def test_daemon_defaults_from_toml(self):
        config = LuigiTomlParser()
        config.data = {"core": {"logging_conf_file": self.logging_conf, "logging_conf_defaults": self.defaults}}
        with patch.object(DaemonLogging, "config", config), patch("logging.config.fileConfig") as file_config:
            self.assertTrue(DaemonLogging._conf(None))
            file_config.assert_called_once_with(self.logging_conf, defaults=self.defaults)

    def test_interface_defaults_from_core_options(self):
        opts = core(logging_conf_file=self.logging_conf, logging_conf_defaults=self.defaults)
        with patch("logging.config.fileConfig") as file_config:
            self.assertTrue(InterfaceLogging._conf(opts))
            file_config.assert_called_once_with(self.logging_conf, defaults=self.defaults, disable_existing_loggers=False)

    def test_interface_no_defaults_preserves_existing_behavior(self):
        opts = SimpleNamespace(logging_conf_file=self.logging_conf)
        with patch("logging.config.fileConfig") as file_config:
            self.assertTrue(InterfaceLogging._conf(opts))
            file_config.assert_called_once_with(self.logging_conf, disable_existing_loggers=False)

    def test_invalid_defaults_are_rejected_before_loading_file(self):
        config = LuigiTomlParser()
        config.data = {"core": {"logging_conf_file": self.logging_conf, "logging_conf_defaults": ["not", "a", "mapping"]}}
        with patch.object(DaemonLogging, "config", config), patch("logging.config.fileConfig") as file_config:
            with self.assertRaisesRegex(ValueError, "logging_conf_defaults must be a mapping"):
                DaemonLogging._conf(None)
            file_config.assert_not_called()

    def test_worker_and_daemon_interpolate_log_filename(self):
        # fileConfig changes global loggers/handlers, so exercise the real
        # configuration in a child process rather than disturbing the test runner.
        contents = textwrap.dedent("""\
            [loggers]
            keys=root
            [handlers]
            keys=file
            [formatters]
            keys=plain
            [logger_root]
            level=INFO
            handlers=file
            [handler_file]
            class=FileHandler
            level=INFO
            formatter=plain
            args=('%(logfilename)s',)
            [formatter_plain]
            format=%(message)s
            """)
        script = textwrap.dedent("""\
            import json
            import logging
            import sys
            import luigi
            from luigi.configuration import LuigiConfigParser
            from luigi.setup_logging import DaemonLogging

            class Task(luigi.Task):
                def complete(self):
                    return True

            defaults = {"logfilename": sys.argv[2]}
            if sys.argv[3] == "build":
                assert luigi.build([Task()], local_scheduler=True,
                                   logging_conf_file=sys.argv[1],
                                   logging_conf_defaults=defaults)
            elif sys.argv[3] == "cli":
                assert luigi.run(["--local-scheduler", "--no-lock",
                                  "--logging-conf-file", sys.argv[1],
                                  "--logging-conf-defaults", json.dumps(defaults)],
                                 main_task_cls=Task)
            else:
                config = LuigiConfigParser()
                config.read_dict({"core": {"logging_conf_file": sys.argv[1],
                                           "logging_conf_defaults": json.dumps(defaults)}})
                DaemonLogging.config = config
                assert DaemonLogging._conf(None)
            logging.getLogger().info("interpolated filename")
            """)
        with tempfile.TemporaryDirectory() as directory:
            config = Path(directory) / "logging.cfg"
            config.write_text(contents)
            for mode in ("build", "cli", "daemon"):
                with self.subTest(mode=mode):
                    log = Path(directory) / f"{mode}.log"
                    subprocess.run([sys.executable, "-c", script, str(config), log.as_posix(), mode], check=True, timeout=30)
                    self.assertIn("interpolated filename", log.read_text())


class PatchedLogging(InterfaceLogging):
    @classmethod
    def _cli(cls, *args):
        cls.calls.append("_cli")
        return "_cli" not in cls.patched

    @classmethod
    def _conf(cls, *args):
        cls.calls.append("_conf")
        return "_conf" not in cls.patched

    @classmethod
    def _section(cls, *args):
        cls.calls.append("_section")
        return "_section" not in cls.patched

    @classmethod
    def _default(cls, *args):
        cls.calls.append("_default")
        return "_default" not in cls.patched


class TestSetup(unittest.TestCase):
    def setUp(self):
        self.opts = type("opts", (), {})
        self.cls = PatchedLogging
        self.cls.calls = []
        self.cls.config = LuigiTomlParser()
        self.cls._configured = False
        self.cls.patched = "_cli", "_conf", "_section", "_default"

    def tearDown(self):
        self.cls.config = get_config()

    def test_configured(self):
        self.cls._configured = True
        result = self.cls.setup(self.opts)
        self.assertEqual(self.cls.calls, [])
        self.assertFalse(result)

    def test_disabled(self):
        self.cls.config.data = {"core": {"no_configure_logging": True}}
        result = self.cls.setup(self.opts)
        self.assertEqual(self.cls.calls, [])
        self.assertFalse(result)

    def test_order(self):
        self.cls.setup(self.opts)
        self.assertEqual(self.cls.calls, ["_cli", "_conf", "_section", "_default"])

    def test_cli(self):
        self.cls.patched = ()
        result = self.cls.setup(self.opts)
        self.assertTrue(result)
        self.assertEqual(self.cls.calls, ["_cli"])

    def test_conf(self):
        self.cls.patched = ("_cli",)
        result = self.cls.setup(self.opts)
        self.assertTrue(result)
        self.assertEqual(self.cls.calls, ["_cli", "_conf"])

    def test_section(self):
        self.cls.patched = ("_cli", "_conf")
        result = self.cls.setup(self.opts)
        self.assertTrue(result)
        self.assertEqual(self.cls.calls, ["_cli", "_conf", "_section"])

    def test_default(self):
        self.cls.patched = ("_cli", "_conf", "_section")
        result = self.cls.setup(self.opts)
        self.assertTrue(result)
        self.assertEqual(self.cls.calls, ["_cli", "_conf", "_section", "_default"])
