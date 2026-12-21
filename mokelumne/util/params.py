"""Helpers for working with Airflow Param objects"""

import json
import os
from typing import Any

from airflow.sdk import Param


def configurable_param(prefix: str, **kwargs: Any) -> Param:
    """
    Read Param overrides directly from the environment without querying Airflow.

    For prefix ``foo_``, set ``MOKELUMNE_PARAM_FOO_TITLE`` and
    ``MOKELUMNE_PARAM_FOO_DESCRIPTION`` as plain text and ``MOKELUMNE_PARAM_FOO_DEFAULT``
    as JSON. A JSON null leaves the original default unchanged.
    """
    env_prefix = f"MOKELUMNE_PARAM_{prefix.upper()}"
    for field in ("title", "description"):
        if (value := os.getenv(f"{env_prefix}{field.upper()}")) is not None:
            kwargs[field] = value

    if (raw_default := os.getenv(f"{env_prefix}DEFAULT")) is not None:
        if (default := json.loads(raw_default)) is not None:
            kwargs["default"] = default

    return Param(**kwargs)
