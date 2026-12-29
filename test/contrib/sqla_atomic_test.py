"""Regression tests for SQLAlchemy completion markers."""

import pytest
import sqlalchemy as sa

import luigi
from luigi.contrib.sqla import CopyToTable, SQLAlchemyTarget

pytestmark = pytest.mark.contrib


def test_copy_and_completion_marker_are_atomic(tmp_path):
    uri = f"sqlite:///{tmp_path / 'workflow.sqlite'}"

    class ImportTask(CopyToTable):
        connection_string = uri
        table = "audit_rows"
        columns = [(["value", sa.String(20)], {})]
        chunk_size = 1

        def rows(self):
            yield ("first",)
            yield ("second",)

    task = ImportTask()
    output = task.output()
    output.create_marker_table()

    # Let data INSERTs succeed, then reject the completion marker INSERT.
    with output.engine.begin() as con:
        con.execute(
            sa.text("""
            CREATE TRIGGER reject_marker BEFORE INSERT ON table_updates
            BEGIN SELECT RAISE(ABORT, 'audit marker unavailable'); END;
        """)
        )

    def rows():
        with output.engine.connect() as conn:
            return conn.execute(sa.text("SELECT value FROM audit_rows ORDER BY value")).scalars().all()

    try:
        failed_attempts = []
        for _ in range(2):
            assert not luigi.build([task], local_scheduler=True, workers=1)
            assert not output.exists()
            failed_attempts.append(rows())
        # Remove injected database fault and let the scheduler retry.
        with output.engine.begin() as con:
            con.execute(sa.text("DROP TRIGGER reject_marker"))
        assert luigi.build([task], local_scheduler=True, workers=1)
        assert output.exists()
        after_retry = rows()
        assert failed_attempts == [[], []]
        assert after_retry == ["first", "second"]
    finally:
        output.engine.dispose()
        SQLAlchemyTarget._engine_dict.pop(uri, None)


def test_standalone_touch_remains_idempotent(tmp_path):
    uri = f"sqlite:///{tmp_path / 'marker.sqlite'}"
    target = SQLAlchemyTarget(uri, "other_rows", "audit-standalone")
    try:
        assert not target.exists()
        target.touch()
        assert target.exists()
        target.touch()
        assert target.exists()
    finally:
        target.engine.dispose()
        SQLAlchemyTarget._engine_dict.pop(uri, None)


def test_regular_localtarget_pipeline_is_idempotent_across_builds(tmp_path):
    uri = f"sqlite:///{tmp_path / 'pipeline.sqlite'}"
    data_path = str(tmp_path / "pipeline.tsv")

    class InputTask(luigi.Task):
        def output(self):
            return luigi.LocalTarget(data_path)

        def run(self):
            with self.output().open("w") as f:
                f.write("a\t1\nb\t2\n")

    class PipelineTask(CopyToTable):
        connection_string = uri
        table = "pipeline_rows"
        columns = [(["name", sa.String(20)], {}), (["value", sa.String(20)], {})]
        chunk_size = 1

        def requires(self):
            return InputTask()

    task = PipelineTask()
    output = task.output()
    try:
        assert luigi.build([task], local_scheduler=True, workers=1)
        assert luigi.build([task], local_scheduler=True, workers=1)
        assert output.exists()
        with output.engine.connect() as conn:
            assert conn.execute(sa.text("SELECT name,value FROM pipeline_rows ORDER BY name")).all() == [("a", "1"), ("b", "2")]
    finally:
        output.engine.dispose()
        SQLAlchemyTarget._engine_dict.pop(uri, None)


@pytest.mark.parametrize("override", ["touch", "exists", "neither"])
def test_copy_preserves_custom_marker_hooks(tmp_path, override):
    uri = f"sqlite:///{tmp_path / 'custom.sqlite'}"
    table_name = f"custom_rows_{override}"
    calls = []

    class CustomTarget(SQLAlchemyTarget):
        pass

    if override == "touch":

        def touch(self):
            calls.append("touch")
            return super(CustomTarget, self).touch()

        CustomTarget.touch = touch
    elif override == "exists":

        def exists(self):
            calls.append("exists")
            return super(CustomTarget, self).exists()

        CustomTarget.exists = exists

    class ImportTask(CopyToTable):
        connection_string = uri
        table = table_name
        columns = [(["value", sa.String(20)], {})]

        def update_id(self):
            return table_name

        def rows(self):
            yield ("custom",)

        def output(self):
            return CustomTarget(uri, self.table, self.update_id())

    task = ImportTask()
    output = task.output()
    try:
        task.run()
        if override != "neither":
            assert override in calls
        assert output.exists()
        with output.engine.connect() as conn:
            assert conn.execute(sa.text(f"SELECT value FROM {table_name}")).scalars().all() == ["custom"]
    finally:
        output.engine.dispose()
        SQLAlchemyTarget._engine_dict.pop(uri, None)


@pytest.mark.parametrize("empty", [False, True], ids=["second-chunk-fails", "empty-input"])
def test_copy_rolls_back_all_chunks_and_handles_empty_input(tmp_path, empty):
    uri = f"sqlite:///{tmp_path / 'chunks.sqlite'}"
    table_name = "empty_rows" if empty else "chunk_rows"
    failed = not empty

    class ImportTask(CopyToTable):
        connection_string = uri
        table = table_name
        columns = [(["value", sa.String(20)], {})]
        chunk_size = 1

        def update_id(self):
            return table_name

        def rows(self):
            if not empty:
                yield ("first",)
                yield ("second",)
                yield ("third",)

        def copy(self, conn, ins_rows, table_bound):
            super().copy(conn, ins_rows, table_bound)
            if failed and ins_rows[0]["_value"] == "second":
                raise RuntimeError("second chunk failed")

    task = ImportTask()
    output = task.output()

    def read_rows():
        with output.engine.connect() as conn:
            return conn.execute(sa.text(f"SELECT value FROM {table_name} ORDER BY value")).scalars().all()

    try:
        if failed:
            assert not luigi.build([task], local_scheduler=True, workers=1)
            assert not output.exists()
            assert read_rows() == []
            failed = False
        assert luigi.build([task], local_scheduler=True, workers=1)
        assert output.exists()
        assert luigi.build([task], local_scheduler=True, workers=1)
        assert read_rows() == ([] if empty else ["first", "second", "third"])
    finally:
        output.engine.dispose()
        SQLAlchemyTarget._engine_dict.pop(uri, None)


def test_copy_rolls_back_on_deferred_marker_commit_failure(tmp_path):
    uri = f"sqlite:///{tmp_path / 'deferred.sqlite'}"

    class ImportTask(CopyToTable):
        connection_string = uri
        table = "deferred_rows"
        columns = [(["value", sa.String(20)], {})]

        def update_id(self):
            return self.table

        def rows(self):
            yield ("value",)

    task = ImportTask()
    output = task.output()
    engine = output.engine

    @sa.event.listens_for(engine, "connect")
    def enable_foreign_keys(connection, record):
        connection.execute("PRAGMA foreign_keys=ON")

    try:
        output.create_marker_table()
        with engine.begin() as conn:
            conn.execute(sa.text("CREATE TABLE allowed_marker_value (id INTEGER PRIMARY KEY)"))
            conn.execute(
                sa.text("""
                CREATE TABLE deferred_marker_value (
                    id INTEGER REFERENCES allowed_marker_value(id) DEFERRABLE INITIALLY DEFERRED
                )
            """)
            )
            conn.execute(
                sa.text("""
                CREATE TRIGGER reject_deferred_marker AFTER INSERT ON table_updates
                BEGIN INSERT INTO deferred_marker_value VALUES (1); END;
            """)
            )

        assert not luigi.build([task], local_scheduler=True, workers=1)
        assert not output.exists()
        with engine.begin() as conn:
            failed_rows = conn.execute(sa.text("SELECT value FROM deferred_rows")).scalars().all()
            conn.execute(sa.text("DROP TRIGGER reject_deferred_marker"))
        assert luigi.build([task], local_scheduler=True, workers=1)
        assert output.exists()
        with engine.connect() as conn:
            assert conn.execute(sa.text("SELECT value FROM deferred_rows")).scalars().all() == ["value"]
        assert failed_rows == []
    finally:
        engine.dispose()
        SQLAlchemyTarget._engine_dict.pop(uri, None)
