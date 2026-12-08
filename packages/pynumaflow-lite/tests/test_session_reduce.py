from pathlib import Path

import pytest

from _test_utils import run_python_server_with_rust_client
from pynumaflow_lite import session_reducer

SOCK_PATH = Path("/tmp/var/run/numaflow/sessionreduce.sock")
SERVER_INFO = Path("/tmp/var/run/numaflow/sessionreducer-server-info")

SCRIPTS = [
    "session_reduce_counter_class.py",
]


@pytest.mark.parametrize("script", SCRIPTS)
def test_python_session_reduce_server_and_rust_client(script: str, tmp_path: Path):
    run_python_server_with_rust_client(
        script=script,
        sock_path=SOCK_PATH,
        server_info_path=SERVER_INFO,
        rust_bin_name="test_session_reduce",
        rust_bin_args=[str(SOCK_PATH)],
    )


def test_session_reduce_data_types_match_pythonic_api():
    datum = session_reducer.Datum(keys=["key"], value=b"value")
    assert datum.keys == ["key"]
    assert datum.value == b"value"
    assert datum.event_time
    assert datum.watermark
    assert datum.headers == {}
    assert "value=b'value'" in repr(datum)
    assert str(datum) == repr(datum)

    message = session_reducer.Message(b"value", keys=["key"], tags=["tag"])
    assert message.value == b"value"
    assert message.keys == ["key"]
    assert message.tags == ["tag"]
    assert message == session_reducer.Message(b"value", keys=["key"], tags=["tag"])
    assert repr(message) == "Message(value=b'value', keys=['key'], tags=['tag'])"
    assert session_reducer.Message.to_drop().tags == ["U+005C__DROP__"]

    assert not hasattr(session_reducer.Message, "message_to_drop")
    assert not hasattr(session_reducer.Datum, "eventtime")
    assert not hasattr(session_reducer, "PyAsyncDatumStream")
