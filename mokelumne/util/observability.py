"""Provides utility functions for observability."""

from typing import List

from airflow.configuration import conf
from airflow.sdk.types import TaskInstance

def task_instance_correlation_id(
        ti: TaskInstance,
        instance_name: str | None = "mokelumne"
    ) -> str:
    """
    Given an Airflow task instance, return a string that can be used as a
    correlation ID that can be passed to another service to identify the
    originating task instance for a request, etc.

    Airflow 3.4 rejects nested Task Loops, so a task instance has at most one
    loop iteration in its correlation ID.

    .. todo:: Decide whether we need to include the task instance's try number
    
    :param ti: An Airflow task instance for which to generate a correlation ID.
    :type ti: TaskInstance
    :param instance_name: The instance name for the Mokelumne deployment.
    :type instance_name: str | None
    :returns: A slash-delimited string containing the correlation ID of the form
        ``{instance_name}/{dag_id}/{run_id}/{task_id}/[iteration-{loop.index}/][{map_index}/]{try_number}``
    :rtype: str
    """

    if not instance_name:
        instance_name = "mokelumne"

    id_parts : List[str] = [instance_name, ti.dag_id, ti.run_id, ti.task_id]

    if ti.loop is not None:
        id_parts.append(f"iteration-{ti.loop.index}")

    if isinstance(ti.map_index, int) and ti.map_index >= 0:
        id_parts.append(str(ti.map_index))

    id_parts.append(str(ti.try_number))

    return "/".join(id_parts)
