from . import (
    pynumaflow_lite,  # type: ignore[attr-defined]  # Rust extension, resolved at runtime
)

# Surface the Python Mapper, BatchMapper, MapStreamer, Reducer, SessionReducer, ReduceStreamer, Accumulator, Sinker,
# Sourcer, SourceTransformer, and SideInput classes under the extension submodules for convenient access
from ._accumulator_dtypes import Accumulator
from ._batchmap_server import BatchMapAsyncServer
from ._batchmapper_dtypes import BatchMapper
from ._map_dtypes import Mapper
from ._map_server import MapAsyncServer
from ._mapstream_dtypes import MapStreamer
from ._mapstream_server import MapStreamAsyncServer
from ._reduce_dtypes import Reducer
from ._reduce_server import ReduceAsyncServer
from ._reducestream_server import ReduceStreamAsyncServer
from ._reducestreamer_dtypes import ReduceStreamer
from ._session_reduce_dtypes import SessionReducer
from ._session_reduce_server import SessionReduceAsyncServer
from ._sideinput_dtypes import SideInput
from ._sink_dtypes import Sinker
from ._sink_server import SinkAsyncServer
from ._source_dtypes import Sourcer
from ._source_server import SourceAsyncServer
from ._sourcetransform_server import SourceTransformAsyncServer
from ._sourcetransformer_dtypes import SourceTransformer
from .pynumaflow_lite import *  # noqa: F403  # Rust extension; exports resolved at runtime

# Submodules are defined by the Rust extension, which also registers them in sys.modules
# as `pynumaflow_lite.<name>`.
from .pynumaflow_lite import (  # type: ignore[attr-defined]
    accumulator,
    batchmapper,
    mapper,
    mapstreamer,
    reducer,
    reducestreamer,
    session_reducer,
    sideinputer,
    sinker,
    sourcer,
    sourcetransformer,
)

mapper.Mapper = Mapper
mapper.MapAsyncServer = MapAsyncServer
batchmapper.BatchMapper = BatchMapper
batchmapper.BatchMapAsyncServer = BatchMapAsyncServer
mapstreamer.MapStreamer = MapStreamer
mapstreamer.MapStreamAsyncServer = MapStreamAsyncServer
reducer.Reducer = Reducer
reducer.ReduceAsyncServer = ReduceAsyncServer
session_reducer.SessionReducer = SessionReducer
session_reducer.SessionReduceAsyncServer = SessionReduceAsyncServer
reducestreamer.ReduceStreamer = ReduceStreamer
reducestreamer.ReduceStreamAsyncServer = ReduceStreamAsyncServer
accumulator.Accumulator = Accumulator
sinker.Sinker = Sinker
sinker.SinkAsyncServer = SinkAsyncServer
sourcer.Sourcer = Sourcer
sourcer.SourceAsyncServer = SourceAsyncServer
sourcetransformer.SourceTransformer = SourceTransformer
sourcetransformer.SourceTransformAsyncServer = SourceTransformAsyncServer
sideinputer.SideInput = SideInput

# Public API
__all__ = [
    "accumulator",
    "batchmapper",
    "mapper",
    "mapstreamer",
    "reducer",
    "reducestreamer",
    "session_reducer",
    "sideinputer",
    "sinker",
    "sourcer",
    "sourcetransformer",
]

__doc__ = pynumaflow_lite.__doc__
