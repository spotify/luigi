import runpy
import sys
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize("installed", [False, True])
def test_esindex_requires_compatible_client(monkeypatch, installed):
    client = SimpleNamespace(__version__=(8, 0, 0), Elasticsearch=object) if installed else None
    monkeypatch.setitem(sys.modules, "elasticsearch", client)
    monkeypatch.setitem(sys.modules, "elasticsearch.connection", None)
    monkeypatch.delitem(sys.modules, "luigi.contrib.esindex", raising=False)
    module = runpy.run_module("luigi.contrib.esindex")

    with pytest.raises(ImportError, match="elasticsearch") as error:
        module["ElasticsearchTarget"]("localhost", 9200, "index", "doc", "update")
    assert isinstance(error.value.__cause__, ImportError)

    class IndexTask(module["CopyToIndex"]):
        index = "index"

    with pytest.raises(ImportError, match="elasticsearch"):
        IndexTask()._init_connection()
