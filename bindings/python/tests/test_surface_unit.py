import pytest

import datalevin
import datalevin.udf as udf_module


def test_removed_jvm_backend_cannot_be_selected():
    with pytest.raises(datalevin.DatalevinConfigurationError):
        datalevin.connect(opts={":backend": ":jvm"})


def test_prepared_public_surface_and_noindex_schema():
    for name in ("PreparedRead", "prepare_pull", "prepare_query", "prepare_get_value",
                 "execute_prepared", "transact_ack", "index_attr"):
        assert callable(getattr(datalevin, name))
        assert name in datalevin.__all__
    assert datalevin.schema_attr(no_index=True) == {":db/noindex": True}
    assert datalevin.schema_attr(no_index=False) == {":db/noindex": False}


def test_udf_descriptor_helper() -> None:
    assert datalevin.UdfDescriptor is udf_module.UdfDescriptor
    assert callable(datalevin.q.udf)
    assert callable(datalevin.q.bind_udf)
    assert callable(datalevin.q.udf_predicate)
    assert callable(datalevin.tx.call_udf)
    assert callable(datalevin.tx.install_udf)
    assert callable(datalevin.tx.uninstall_udf)
    assert udf_module.udf_descriptor("math/inc") == {
        ":udf/lang": ":java",
        ":udf/kind": ":query-fn",
        ":udf/id": ":math/inc",
    }
    assert udf_module.udf_descriptor(
        {"id": "math/positive?", "kind": "predicate", "version": "v1"}
    ) == {
        ":udf/lang": ":java",
        ":udf/kind": ":predicate",
        ":udf/id": ":math/positive?",
        ":udf/version": "v1",
    }



def test_public_surface_loads_without_java():
    assert all(hasattr(datalevin, name) for name in datalevin.__all__)
    assert not hasattr(datalevin, "start_jvm")
    assert not hasattr(datalevin, "interop")
