"""
Loads config/config.yaml and sets up logging. Every Python and Spark file imports this.
Owner: M1

Usage:
    from config.settings import load_config, get_logger, jdbc_url, jdbc_properties
    cfg = load_config()
    log = get_logger(__name__)
"""
import logging
import os

import yaml

_CONFIG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "config.yaml")


def load_config(path=_CONFIG_PATH):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_logger(name, level=logging.INFO):
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
        logger.addHandler(handler)
    logger.setLevel(level)
    return logger


def jdbc_url(cfg):
    s = cfg["sqlserver"]
    return ("jdbc:sqlserver://%s:%s;databaseName=%s;encrypt=%s;trustServerCertificate=%s"
            % (s["host"], s["port"], s["database"], s["encrypt"], s["trust_server_certificate"]))


def jdbc_properties(cfg):
    s = cfg["sqlserver"]
    password = os.environ.get(s["password_env"])
    if not password:
        raise RuntimeError("Set the environment variable %s to the %s password" % (s["password_env"], s["user"]))
    return {"user": s["user"], "password": password, "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver"}
