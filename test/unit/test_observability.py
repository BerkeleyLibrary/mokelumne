"""Unit tests for observability functions."""

from types import SimpleNamespace

import pytest

from mokelumne.util.observability import task_instance_correlation_id
from test.conftest import mock_ti

class TestObservability:

    @pytest.mark.parametrize(
        "instance_name,dag_id,run_id,task_id,loop_index,map_index,try_number,expected_correlation_id",
        [
            pytest.param(
                "production", "make_rocket_go", "1234", "fire_boosters", None, 1, 1,
                "production/make_rocket_go/1234/fire_boosters/1/1",
                id="with_mapped_task"
            ),
            pytest.param(
                "staging", "bake_cookies", "abcd", "add_eggs", None, -1, 1,
                "staging/bake_cookies/abcd/add_eggs/1",
                id="without_mapped_task"),
            pytest.param(
                "dev", "make_pasta", "5678", "boil_water", None, None, 1,
                "dev/make_pasta/5678/boil_water/1",
                id="without_mapped_task_but_map_index_is_none"),
            pytest.param(
                None, "rotate_widget", "rstlne", "grab_wrench", None, -1, 1,
                "mokelumne/rotate_widget/rstlne/grab_wrench/1",
                id="with_default_instance_name"
            ),
            pytest.param(
                "test", "pdf_creation", "run", "submit", 2, 0, 1,
                "test/pdf_creation/run/submit/iteration-2/0/1", id="loop_first_try",
            ),
            pytest.param(
                "test", "pdf_creation", "run", "submit", 2, 0, 2,
                "test/pdf_creation/run/submit/iteration-2/0/2", id="loop_retry",
            ),
            pytest.param(
                "test", "pdf_creation", "run", "submit", 3, 0, 1,
                "test/pdf_creation/run/submit/iteration-3/0/1", id="next_iteration",
            ),
        ]
    )
    def test_task_instance_correlation_id(
        self,
        instance_name: str | None,
        dag_id: str,
        run_id: str,
        task_id: str,
        loop_index: int | None,
        map_index: int | None,
        try_number: int,
        expected_correlation_id: str
    ):
        ti = mock_ti(
            dag_id=dag_id, run_id=run_id, task_id=task_id, map_index=map_index,
            loop=SimpleNamespace(index=loop_index) if loop_index is not None else None,
            try_number=try_number,
        )

        assert task_instance_correlation_id(
            ti=ti, instance_name=instance_name
        ) == expected_correlation_id
